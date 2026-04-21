using System.Net.Http.Json;
using System.Text.Json;
using DedupeWaterfall.Core.Exceptions;
using DedupeWaterfall.Core.Interfaces;
using DedupeWaterfall.Core.Kafka.Messages;
using DedupeWaterfall.Core.Models;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;

namespace DedupeWaterfall.Lenders.Zype.Services;

public class ZypeDedupeClient : ILenderDedupeClient
{
    public int LenderId => 145;
    public string LenderCode => "ZYPE";

    private readonly HttpClient _httpClient;
    private readonly string _dedupeEndpoint;
    private readonly ILogger<ZypeDedupeClient> _logger;

    public ZypeDedupeClient(HttpClient httpClient,
        IConfiguration configuration,
        ILogger<ZypeDedupeClient> logger)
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
            _logger.LogError(ex, "HTTP call to Zype dedupe API failed for GuserId={GuserId}", request.GuserId);
            throw new LenderApiException(LenderId, $"Zype API call failed: {ex.Message}", ex);
        }

        if (!response.IsSuccessStatusCode)
        {
            _logger.LogWarning("Zype returned HTTP {Status} for GuserId={GuserId}",
                (int)response.StatusCode, request.GuserId);
            throw new LenderApiException(LenderId,
                $"Zype returned HTTP {(int)response.StatusCode}",
                (int)response.StatusCode);
        }

        try
        {
            using var doc = JsonDocument.Parse(rawResponse);
            var decision = doc.RootElement.TryGetProperty("decision", out var d)
                ? d.GetString() : null;
            var isApproved = decision == "ACCEPT";

            return new LenderDedupeResult
            {
                IsApproved = isApproved,
                RawResponse = rawResponse
            };
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to parse Zype response: {Raw}", rawResponse);
            throw new LenderApiException(LenderId, $"Zype response parse error: {ex.Message}", ex);
        }
    }
}
