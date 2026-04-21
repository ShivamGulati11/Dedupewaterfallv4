using System.Net.Http.Json;
using System.Text.Json;
using DedupeWaterfall.Core.Exceptions;
using DedupeWaterfall.Core.Interfaces;
using DedupeWaterfall.Core.Kafka.Messages;
using DedupeWaterfall.Core.Models;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;

namespace DedupeWaterfall.Lenders.CV.Services;

public class CVDedupeClient : ILenderDedupeClient
{
    public int LenderId => 77;
    public string LenderCode => "CV";

    private readonly HttpClient _httpClient;
    private readonly string _dedupeEndpoint;
    private readonly ILogger<CVDedupeClient> _logger;

    public CVDedupeClient(HttpClient httpClient,
        IConfiguration configuration,
        ILogger<CVDedupeClient> logger)
    {
        _httpClient = httpClient;
        _dedupeEndpoint = configuration["Lender:DedupeEndpoint"] ?? "/dedupe/check";
        _logger = logger;
    }

    public async Task<LenderDedupeResult> CheckDedupeAsync(
        LeadRequestMessage request, CancellationToken ct)
    {
        var payload = new
        {
            guser_id = request.GuserId,
            mobile = request.Mobile,
            pan = request.Pan
        };

        HttpResponseMessage response;
        string rawResponse;

        try
        {
            response = await _httpClient.PostAsJsonAsync(_dedupeEndpoint, payload, ct);
            rawResponse = await response.Content.ReadAsStringAsync(ct);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "HTTP call to CV dedupe API failed for GuserId={GuserId}", request.GuserId);
            throw new LenderApiException(LenderId, $"CV API call failed: {ex.Message}", ex);
        }

        if (!response.IsSuccessStatusCode)
        {
            _logger.LogWarning("CV returned HTTP {Status} for GuserId={GuserId}",
                (int)response.StatusCode, request.GuserId);
            throw new LenderApiException(LenderId,
                $"CV returned HTTP {(int)response.StatusCode}",
                (int)response.StatusCode);
        }

        try
        {
            using var doc = JsonDocument.Parse(rawResponse);
            var leadStatus = doc.RootElement.TryGetProperty("lead_status", out var s)
                ? s.GetString() : null;
            var isApproved = leadStatus == "FRESH";

            return new LenderDedupeResult
            {
                IsApproved = isApproved,
                RawResponse = rawResponse
            };
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to parse CV response: {Raw}", rawResponse);
            throw new LenderApiException(LenderId, $"CV response parse error: {ex.Message}", ex);
        }
    }
}
