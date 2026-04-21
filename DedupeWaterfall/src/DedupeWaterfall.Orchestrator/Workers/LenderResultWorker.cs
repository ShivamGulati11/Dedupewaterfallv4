using Confluent.Kafka;
using DedupeWaterfall.Core.Events;
using DedupeWaterfall.Core.Interfaces;
using DedupeWaterfall.Core.Kafka;
using DedupeWaterfall.Core.Kafka.Messages;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using System.Text.Json;

namespace DedupeWaterfall.Orchestrator.Workers;

public class LenderResultWorker : BackgroundService
{
    private const string ConsumerGroup = "waterfall-result-group";

    private readonly IConsumer<string, string> _consumer;
    private readonly IWaterfallConfigRepository _configRepo;
    private readonly IWaterfallRunRepository _runRepo;
    private readonly IDedupeHitRepository _hitRepo;
    private readonly IEventLogRepository _eventLog;
    private readonly IKafkaProducer _kafkaProducer;
    private readonly ILogger<LenderResultWorker> _logger;

    public LenderResultWorker(
        IConsumer<string, string> consumer,
        IWaterfallConfigRepository configRepo,
        IWaterfallRunRepository runRepo,
        IDedupeHitRepository hitRepo,
        IEventLogRepository eventLog,
        IKafkaProducer kafkaProducer,
        ILogger<LenderResultWorker> logger)
    {
        _consumer = consumer;
        _configRepo = configRepo;
        _runRepo = runRepo;
        _hitRepo = hitRepo;
        _eventLog = eventLog;
        _kafkaProducer = kafkaProducer;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _consumer.Subscribe(KafkaTopics.LenderResult);
        _logger.LogInformation("LenderResultWorker subscribed to {Topic}", KafkaTopics.LenderResult);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var result = _consumer.Consume(stoppingToken);
                if (result?.Message?.Value == null) continue;

                await ProcessMessageAsync(result, stoppingToken);
            }
            catch (OperationCanceledException) { break; }
            catch (ConsumeException ex)
            {
                _logger.LogError(ex, "Kafka consume error: {Reason}", ex.Error.Reason);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Unhandled error in LenderResultWorker.");
            }
        }

        _consumer.Close();
    }

    private async Task ProcessMessageAsync(
        ConsumeResult<string, string> result, CancellationToken ct)
    {
        LenderResultMessage message;
        try
        {
            message = JsonSerializer.Deserialize<LenderResultMessage>(result.Message.Value)
                ?? throw new InvalidOperationException("Null deserialized message.");
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to deserialize LenderResultMessage. Committing to skip.");
            _consumer.StoreOffset(result);
            _consumer.Commit(result);
            return;
        }

        _logger.LogInformation(
            "Processing LenderResult: RunId={RunId}, LeadId={LeadId}, LenderId={LenderId}, Status={Status}",
            message.RunId, message.LeadId, message.LenderId, message.Status);

        try
        {
            if (message.Status == "Approved")
            {
                await HandleApprovedAsync(message, ct);
            }
            else if (message.Status == "Rejected")
            {
                await HandleRejectedAsync(message, ct);
            }
            else
            {
                _logger.LogWarning("Unknown status {Status} for RunId={RunId}", message.Status, message.RunId);
            }

            _consumer.StoreOffset(result);
            _consumer.Commit(result);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex,
                "Error processing LenderResultMessage RunId={RunId}, LeadId={LeadId}",
                message.RunId, message.LeadId);
            // Do not commit — let the message be replayed
        }
    }

    private async Task HandleApprovedAsync(LenderResultMessage message, CancellationToken ct)
    {
        await _runRepo.UpdateStatusAsync(
            message.RunId, "Approved", message.SequenceOrder, message.LenderId, ct);

        await _eventLog.BufferAsync(message.RunId, message.LeadId, message.LenderId,
            WaterfallEventType.DedupeApproved,
            new { message.LenderId, message.LenderCode, message.SequenceOrder }, ct);

        await _eventLog.BufferAsync(message.RunId, message.LeadId, message.LenderId,
            WaterfallEventType.WaterfallComplete,
            new { winningLenderId = message.LenderId, reason = "Approved" }, ct);
    }

    private async Task HandleRejectedAsync(LenderResultMessage message, CancellationToken ct)
    {
        await _eventLog.BufferAsync(message.RunId, message.LeadId, message.LenderId,
            WaterfallEventType.DedupeRejected,
            new { message.LenderId, message.LenderCode, message.SequenceOrder }, ct);

        // Load snapshot to find next lender
        var snapshot = await _configRepo.GetSnapshotAsync(message.SnapshotId, ct);
        var nextLender = snapshot
            .Where(s => s.SequenceOrder > message.SequenceOrder
                        && !message.SkipLenderIds.Contains(s.LenderId))
            .OrderBy(s => s.SequenceOrder)
            .FirstOrDefault();

        if (nextLender == null)
        {
            // No more lenders — waterfall exhausted
            await _runRepo.UpdateStatusAsync(message.RunId, "RejectedAll",
                message.SequenceOrder, null, ct);
            await _eventLog.BufferAsync(message.RunId, message.LeadId, null,
                WaterfallEventType.WaterfallComplete,
                new { reason = "RejectedAll" }, ct);
            return;
        }

        // Insert pending hit for next lender
        await _hitRepo.InsertPendingAsync(
            message.RunId, message.LeadId, nextLender.LenderId, nextLender.SequenceOrder, ct);

        // Update run status
        await _runRepo.UpdateStatusAsync(message.RunId, "InProgress",
            nextLender.SequenceOrder, null, ct);

        await _eventLog.BufferAsync(message.RunId, message.LeadId, nextLender.LenderId,
            WaterfallEventType.DedupeHitInitiated,
            new { nextLender.LenderId, nextLender.LenderCode, nextLender.SequenceOrder }, ct);

        // Produce request to next lender
        var nextRequest = new LeadRequestMessage
        {
            MessageId = Guid.NewGuid(),
            BaseId = message.BaseId,
            RunId = message.RunId,
            LeadId = message.LeadId,
            GuserId = message.GuserId,
            Mobile = message.Mobile,
            Pan = message.Pan,
            FullName = message.FullName,
            SnapshotId = message.SnapshotId,
            SkipLenderIds = new List<int>(message.SkipLenderIds) { message.LenderId },
            CachedStatuses = new Dictionary<int, string>(message.CachedStatuses)
            {
                [message.LenderId] = "Rejected"
            },
            LenderId = nextLender.LenderId,
            LenderCode = nextLender.LenderCode,
            SequenceOrder = nextLender.SequenceOrder,
            CorrelationId = message.CorrelationId,
            Timestamp = DateTime.UtcNow
        };

        await _kafkaProducer.ProduceAsync(
            KafkaTopics.LenderRequest(nextLender.LenderId),
            message.LeadId.ToString(),
            nextRequest,
            ct);
    }

    public override void Dispose()
    {
        _consumer.Dispose();
        base.Dispose();
    }
}
