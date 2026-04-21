using Confluent.Kafka;
using DedupeWaterfall.Core.Events;
using DedupeWaterfall.Core.Exceptions;
using DedupeWaterfall.Core.Interfaces;
using DedupeWaterfall.Core.Kafka;
using DedupeWaterfall.Core.Kafka.Messages;
using DedupeWaterfall.Data.Services;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;
using System.Text.Json;

namespace DedupeWaterfall.Lenders.Zype.Workers;

public class LenderDedupeWorker : BackgroundService
{
    private const int LenderId = 145;
    private const string LenderCode = "ZYPE";
    private const int MaxRetryCount = 3;

    private readonly IConsumer<string, string> _consumer;
    private readonly ILenderDedupeClient _dedupeClient;
    private readonly IDedupeResultCacheRepository _cacheRepo;
    private readonly IDedupeHitRepository _hitRepo;
    private readonly IEventLogRepository _eventLog;
    private readonly IKafkaProducer _kafkaProducer;
    private readonly ILenderConfigService _lenderConfig;
    private readonly HitBufferService _hitBuffer;
    private readonly IConnectionMultiplexer _redis;
    private readonly ILogger<LenderDedupeWorker> _logger;

    public LenderDedupeWorker(
        IConsumer<string, string> consumer,
        ILenderDedupeClient dedupeClient,
        IDedupeResultCacheRepository cacheRepo,
        IDedupeHitRepository hitRepo,
        IEventLogRepository eventLog,
        IKafkaProducer kafkaProducer,
        ILenderConfigService lenderConfig,
        HitBufferService hitBuffer,
        IConnectionMultiplexer redis,
        ILogger<LenderDedupeWorker> logger)
    {
        _consumer = consumer;
        _dedupeClient = dedupeClient;
        _cacheRepo = cacheRepo;
        _hitRepo = hitRepo;
        _eventLog = eventLog;
        _kafkaProducer = kafkaProducer;
        _lenderConfig = lenderConfig;
        _hitBuffer = hitBuffer;
        _redis = redis;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var topic = KafkaTopics.LenderRequest(LenderId);
        _consumer.Subscribe(topic);
        _logger.LogInformation("LenderDedupeWorker subscribed to {Topic}", topic);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var config = await _lenderConfig.GetByIdAsync(LenderId, stoppingToken);
                if (!IsWithinProcessingWindow(config))
                {
                    _logger.LogInformation("Outside processing window for LenderId={LenderId}. Sleeping 60s.", LenderId);
                    await _eventLog.BufferAsync(0, 0, LenderId,
                        WaterfallEventType.OutsideProcessingWindow, null, stoppingToken);
                    await Task.Delay(TimeSpan.FromSeconds(60), stoppingToken);
                    continue;
                }

                if (!await TryAcquireRateLimitTokenAsync(config.MaxLeadsPerMinute, stoppingToken))
                {
                    var msUntilNextMinute = MillisecondsUntilNextMinute();
                    _logger.LogInformation("Rate limit reached for LenderId={LenderId}. Sleeping {Ms}ms.", LenderId, msUntilNextMinute);
                    await Task.Delay(msUntilNextMinute, stoppingToken);
                    continue;
                }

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
                _logger.LogError(ex, "Unhandled error in LenderDedupeWorker for LenderId={LenderId}", LenderId);
            }
        }

        _consumer.Close();
    }

    private async Task ProcessMessageAsync(
        ConsumeResult<string, string> result, CancellationToken ct)
    {
        LeadRequestMessage message;
        try
        {
            message = JsonSerializer.Deserialize<LeadRequestMessage>(result.Message.Value)
                ?? throw new InvalidOperationException("Null message.");
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to deserialize LeadRequestMessage.");
            _consumer.StoreOffset(result);
            _consumer.Commit(result);
            return;
        }

        var hitId = await _hitRepo.InsertPendingAsync(
            message.RunId, message.LeadId, LenderId, message.SequenceOrder, ct);

        try
        {
            var dedupeResult = await _dedupeClient.CheckDedupeAsync(message, ct);
            var hitStatus = dedupeResult.IsApproved ? "Approved" : "Rejected";
            var now = DateTime.UtcNow;

            await _cacheRepo.UpsertAsync(LenderId, message.GuserId, hitStatus, 5, ct);
            await _hitBuffer.PushHitAsync(new DedupeHitUpdate(
                hitId, hitStatus, dedupeResult.ErrorDetail, 0, now, now));

            var resultMessage = BuildResultMessage(message, hitStatus);
            await _kafkaProducer.ProduceAsync(
                KafkaTopics.LenderResult, message.LeadId.ToString(), resultMessage, ct);

            _consumer.StoreOffset(result);
            _consumer.Commit(result);
        }
        catch (LenderApiException ex)
        {
            var currentRetry = await GetRetryCountAsync(hitId);
            var newRetryCount = currentRetry + 1;

            if (newRetryCount < MaxRetryCount)
            {
                await _hitBuffer.PushHitAsync(new DedupeHitUpdate(
                    hitId, "Pending", ex.Message, newRetryCount, null, null));
            }
            else
            {
                await _hitBuffer.PushHitAsync(new DedupeHitUpdate(
                    hitId, "Error", ex.Message, newRetryCount, null, null));

                await _kafkaProducer.ProduceAsync(
                    KafkaTopics.LenderDlq(LenderId),
                    message.LeadId.ToString(),
                    result.Message.Value,
                    ct);

                _consumer.StoreOffset(result);
                _consumer.Commit(result);
            }
        }
    }

    private static LenderResultMessage BuildResultMessage(LeadRequestMessage src, string status) =>
        new()
        {
            BaseId = src.BaseId,
            RunId = src.RunId,
            LeadId = src.LeadId,
            GuserId = src.GuserId,
            Mobile = src.Mobile,
            Pan = src.Pan,
            FullName = src.FullName,
            SnapshotId = src.SnapshotId,
            SkipLenderIds = src.SkipLenderIds,
            CachedStatuses = src.CachedStatuses,
            LenderId = LenderId,
            LenderCode = LenderCode,
            SequenceOrder = src.SequenceOrder,
            Status = status,
            CorrelationId = src.CorrelationId,
            Timestamp = DateTime.UtcNow
        };

    private static bool IsWithinProcessingWindow(DedupeWaterfall.Core.Models.LenderMasterConfig config)
    {
        if (config.ProcessingWindowStart == null || config.ProcessingWindowEnd == null)
            return true;
        var now = DateTime.UtcNow.TimeOfDay;
        return now >= config.ProcessingWindowStart.Value && now <= config.ProcessingWindowEnd.Value;
    }

    private async Task<bool> TryAcquireRateLimitTokenAsync(int maxPerMinute, CancellationToken ct)
    {
        var key = $"ratelimit:{LenderId}:{DateTime.UtcNow:yyyyMMddHHmm}";
        var db = _redis.GetDatabase();
        var count = await db.StringIncrementAsync(key);
        if (count == 1)
            await db.KeyExpireAsync(key, TimeSpan.FromSeconds(70));

        if (count > maxPerMinute)
        {
            await db.StringDecrementAsync(key);
            await _eventLog.BufferAsync(0, 0, LenderId, WaterfallEventType.RateLimitPaused,
                new { maxPerMinute, count }, ct);
            return false;
        }
        return true;
    }

    private static int MillisecondsUntilNextMinute()
    {
        var now = DateTime.UtcNow;
        var nextMinute = now.AddSeconds(60 - now.Second).AddMilliseconds(-now.Millisecond);
        return (int)(nextMinute - now).TotalMilliseconds;
    }

    private async Task<int> GetRetryCountAsync(long hitId)
    {
        var db = _redis.GetDatabase();
        var key = $"retry:{hitId}";
        var val = await db.StringGetAsync(key);
        return val.HasValue ? (int)val : 0;
    }

    public override void Dispose()
    {
        _consumer.Dispose();
        base.Dispose();
    }
}
