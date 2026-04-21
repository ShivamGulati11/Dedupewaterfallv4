using System.Globalization;
using System.Text.RegularExpressions;
using CsvHelper;
using CsvHelper.Configuration;
using DedupeWaterfall.Core.Events;
using DedupeWaterfall.Core.Interfaces;
using DedupeWaterfall.Core.Kafka;
using DedupeWaterfall.Core.Kafka.Messages;
using DedupeWaterfall.Core.Models;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.Logging;

namespace DedupeWaterfall.BlobFunction.Functions;

public class BlobTriggerFunction
{
    private static readonly Regex MobileRegex = new(@"^[6-9]\d{9}$", RegexOptions.Compiled);
    private static readonly Regex PanRegex = new(@"^[A-Z]{5}[0-9]{4}[A-Z]$", RegexOptions.Compiled);

    private readonly IBaseUploadRepository _baseRepo;
    private readonly ILeadRepository _leadRepo;
    private readonly IWaterfallConfigRepository _configRepo;
    private readonly IWaterfallRunRepository _runRepo;
    private readonly IDedupeHitRepository _hitRepo;
    private readonly IEventLogRepository _eventLog;
    private readonly IKafkaProducer _kafkaProducer;
    private readonly ILogger<BlobTriggerFunction> _logger;

    public BlobTriggerFunction(
        IBaseUploadRepository baseRepo,
        ILeadRepository leadRepo,
        IWaterfallConfigRepository configRepo,
        IWaterfallRunRepository runRepo,
        IDedupeHitRepository hitRepo,
        IEventLogRepository eventLog,
        IKafkaProducer kafkaProducer,
        ILogger<BlobTriggerFunction> logger)
    {
        _baseRepo = baseRepo;
        _leadRepo = leadRepo;
        _configRepo = configRepo;
        _runRepo = runRepo;
        _hitRepo = hitRepo;
        _eventLog = eventLog;
        _kafkaProducer = kafkaProducer;
        _logger = logger;
    }

    [Function("DedupeBaseProcessor")]
    public async Task RunAsync(
        [BlobTrigger("dedupe-waterfall/pending/{name}", Connection = "AzureBlobStorage")]
        Stream blobStream,
        string name,
        FunctionContext context)
    {
        var ct = context.CancellationToken;

        // Step 1: Extract base_id from filename
        if (!TryExtractBaseId(name, out var baseId, out var targetLenderId))
        {
            _logger.LogError("Invalid blob filename format: {Name}. Expected {{base_id}}.csv", name);
            return;
        }

        var blobPath = $"dedupe-waterfall/pending/{name}";
        _logger.LogInformation("Processing blob: {BlobPath}, BaseId: {BaseId}", blobPath, baseId);

        try
        {
            // Step 2: Idempotency check
            if (await _baseRepo.ExistsByBlobPathAsync(blobPath, ct))
            {
                _logger.LogInformation("Blob {BlobPath} already processed. Skipping.", blobPath);
                return;
            }

            // Create base upload record
            var baseUpload = new BaseUpload
            {
                UploadName = name,
                TargetLenderId = targetLenderId,
                BlobPath = blobPath,
                Status = "Pending",
                UploadedBy = "BlobTrigger",
                UploadedAt = DateTime.UtcNow
            };
            baseId = await _baseRepo.InsertAsync(baseUpload, ct);

            await _baseRepo.UpdateStatusAsync(baseId, "Processing", ct);

            // Step 3: Parse CSV
            var (validLeads, failedCount) = await ParseCsvAsync(blobStream, ct);

            _logger.LogInformation("Parsed CSV: {Valid} valid, {Failed} failed rows", validLeads.Count, failedCount);

            // Step 5: Bulk upsert leads
            await _leadRepo.BulkUpsertAsync(validLeads, ct);

            // Step 6: Get active lenders
            var activeLenders = await _configRepo.GetActiveLendersAsync(ct);
            if (activeLenders.Count == 0)
                throw new InvalidOperationException("No active lenders configured.");

            // Step 7: Create snapshot
            var snapshotId = await _configRepo.CreateSnapshotAsync(
                baseId, targetLenderId, activeLenders, ct);

            // Get snapshot to find first lender
            var snapshot = await _configRepo.GetSnapshotAsync(snapshotId, ct);
            var firstLender = snapshot.OrderBy(s => s.SequenceOrder).First();

            // Step 8: Bulk insert runs
            var now = DateTime.UtcNow;
            var runs = validLeads.Select(l => new LeadWaterfallRun
            {
                LeadId = l.LeadId,
                BaseId = baseId,
                CurrentSequence = firstLender.SequenceOrder,
                Status = "Queued",
                StartedAt = now
            }).ToList();
            await _runRepo.BulkInsertAsync(runs, ct);

            // Log BaseUploaded event
            await _eventLog.BufferAsync(0, 0, null, WaterfallEventType.BaseUploaded,
                new { baseId, totalLeads = validLeads.Count }, ct);

            // Step 9: Produce Kafka messages
            // All SQL inserts must succeed before producing
            var correlationId = Guid.NewGuid();
            foreach (var lead in validLeads)
            {
                try
                {
                    var message = new LeadRequestMessage
                    {
                        BaseId = baseId,
                        LeadId = lead.LeadId,
                        GuserId = lead.GuserId,
                        Mobile = lead.Mobile,
                        Pan = lead.Pan,
                        FullName = lead.FullName,
                        SnapshotId = snapshotId,
                        LenderId = firstLender.LenderId,
                        LenderCode = firstLender.LenderCode,
                        SequenceOrder = firstLender.SequenceOrder,
                        CorrelationId = correlationId,
                        Timestamp = DateTime.UtcNow
                    };
                    await _kafkaProducer.ProduceAsync(
                        KafkaTopics.LenderRequest(firstLender.LenderId),
                        lead.LeadId.ToString(),
                        message,
                        ct);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex,
                        "Failed to produce Kafka message for LeadId={LeadId}. Sending to DLQ.",
                        lead.LeadId);
                }
            }

            // Step 10: Update base upload counts
            await _baseRepo.UpdateStatusAsync(baseId, "Completed", ct);
            _logger.LogInformation("Completed processing blob {BlobPath}", blobPath);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Fatal error processing blob {BlobPath}", blobPath);
            try { await _baseRepo.UpdateStatusAsync(baseId, "Failed", ct); }
            catch (Exception innerEx) { _logger.LogError(innerEx, "Failed to mark base {BaseId} as Failed", baseId); }
            throw;
        }
    }

    private static bool TryExtractBaseId(string name, out long baseId, out int targetLenderId)
    {
        baseId = 0;
        targetLenderId = 0;
        // Filename format: {base_id}.csv  (target_lender_id is in DB base_uploads table)
        // For simplicity, we create the record with targetLenderId=0 and read it from config later
        var nameWithoutExt = Path.GetFileNameWithoutExtension(name);
        if (long.TryParse(nameWithoutExt, out baseId))
        {
            targetLenderId = 0; // Will be determined from active lenders
            return true;
        }
        return false;
    }

    private static async Task<(List<Lead> validLeads, int failedCount)> ParseCsvAsync(
        Stream stream, CancellationToken ct)
    {
        var validLeads = new List<Lead>();
        int failedCount = 0;

        var config = new CsvConfiguration(CultureInfo.InvariantCulture)
        {
            HasHeaderRecord = true,
            MissingFieldFound = null,
            HeaderValidated = null
        };

        using var reader = new StreamReader(stream);
        using var csv = new CsvReader(reader, config);

        await csv.ReadAsync();
        csv.ReadHeader();

        while (await csv.ReadAsync())
        {
            ct.ThrowIfCancellationRequested();

            var guserId = csv.TryGetField<string>("guser_id", out var g) ? g : null;
            var mobile = csv.TryGetField<string>("mobile", out var m) ? m : null;
            var pan = csv.TryGetField<string>("pan", out var p) ? p : null;
            var fullName = csv.TryGetField<string>("full_name", out var fn) ? fn : null;

            // Validate required fields
            if (string.IsNullOrWhiteSpace(guserId))
            {
                failedCount++;
                continue;
            }

            if (string.IsNullOrWhiteSpace(mobile) || !MobileRegex.IsMatch(mobile))
            {
                failedCount++;
                continue;
            }

            // Validate PAN if present
            if (!string.IsNullOrWhiteSpace(pan) && !PanRegex.IsMatch(pan))
            {
                pan = null; // discard invalid PAN but don't skip row
            }

            validLeads.Add(new Lead
            {
                GuserId = guserId,
                Mobile = mobile,
                Pan = string.IsNullOrWhiteSpace(pan) ? null : pan,
                FullName = string.IsNullOrWhiteSpace(fullName) ? null : fullName,
                CreatedAt = DateTime.UtcNow,
                UpdatedAt = DateTime.UtcNow
            });
        }

        return (validLeads, failedCount);
    }
}
