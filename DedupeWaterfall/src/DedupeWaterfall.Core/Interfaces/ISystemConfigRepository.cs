namespace DedupeWaterfall.Core.Interfaces;

public interface ISystemConfigRepository
{
    Task<string?> GetValueAsync(string key, CancellationToken ct);
    Task<int> GetIntAsync(string key, int defaultValue, CancellationToken ct);
}
