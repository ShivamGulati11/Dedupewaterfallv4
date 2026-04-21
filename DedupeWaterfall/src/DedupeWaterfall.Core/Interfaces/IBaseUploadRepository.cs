using DedupeWaterfall.Core.Models;

namespace DedupeWaterfall.Core.Interfaces;

public interface IBaseUploadRepository
{
    Task<long> InsertAsync(BaseUpload upload, CancellationToken ct);
    Task UpdateStatusAsync(long baseId, string status, CancellationToken ct);
    Task<bool> ExistsByBlobPathAsync(string blobPath, CancellationToken ct);
}
