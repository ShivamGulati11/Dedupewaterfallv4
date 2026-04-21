# How to Add a New Lender to DedupeWaterfall

This guide walks you through adding a new lender to the waterfall dedupe pipeline end-to-end.
No changes are required to `DedupeWaterfall.Orchestrator`, `DedupeWaterfall.BlobFunction`, or `DedupeWaterfall.Core`.

---

## Step 1 — Add a Row to `lender_master_config`

Insert a new row into the `lender_master_config` table in Azure SQL:

```sql
INSERT INTO lender_master_config
    (lender_id, lender_code, lender_name, sequence_order, max_leads_per_minute,
     processing_window_start, processing_window_end, is_active)
VALUES
    (200, 'NEWLENDER', 'New Lender Name', 4, 500,
     '09:00:00', '21:00:00', 1);
```

> **Important rules:**
> - `lender_id` must be a unique integer (e.g. `200`). This ID is used in Kafka topic names.
> - `sequence_order` controls where this lender falls in the default waterfall sequence.
> - `max_leads_per_minute` enforces the Redis-based rate limit.
> - `processing_window_start` / `processing_window_end` are optional (NULL = always active).
> - Set `is_active = 1` when ready to go live. The `LenderConfigService` cache refreshes every 5 minutes.

---

## Step 2 — Create Kafka Topics

Create two Kafka topics for the new lender (replace `200` with your actual `lender_id`):

```bash
kafka-topics.sh --bootstrap-server YOUR_VM_IP:9094 --create \
  --topic dedupe.200.request \
  --partitions 6 \
  --replication-factor 2

kafka-topics.sh --bootstrap-server YOUR_VM_IP:9094 --create \
  --topic dedupe.200.request.dlq \
  --partitions 2 \
  --replication-factor 2
```

Topic naming is handled automatically by `KafkaTopics.LenderRequest(lenderId)` and `KafkaTopics.LenderDlq(lenderId)` in `DedupeWaterfall.Core`.

---

## Step 3 — Create the Raw Result Table in SQL

Create a lender-specific raw result table following the same pattern as `kb_dedupe_result`, `zype_dedupe_result`, and `cv_dedupe_result`:

```sql
CREATE TABLE newlender_dedupe_result (
    id            BIGINT IDENTITY(1,1) PRIMARY KEY,
    lead_id       BIGINT NOT NULL,
    guser_id      VARCHAR(100) NOT NULL,
    mobile        VARCHAR(20) NOT NULL,
    pan           VARCHAR(20) NULL,
    raw_response  NVARCHAR(MAX) NOT NULL,
    is_approved   BIT NOT NULL,
    created_at    DATETIME NOT NULL DEFAULT GETUTCDATE()
);
CREATE INDEX IX_newlender_dedupe_result_guser_id ON newlender_dedupe_result (guser_id);
```

---

## Step 4 — Copy `DedupeWaterfall.Lenders.CV` as a Template

```bash
cp -r src/DedupeWaterfall.Lenders.CV src/DedupeWaterfall.Lenders.NewLender
```

Then rename all files and references:

| Old name | New name |
|---|---|
| `DedupeWaterfall.Lenders.CV.csproj` | `DedupeWaterfall.Lenders.NewLender.csproj` |
| `Services/CVDedupeClient.cs` | `Services/NewLenderDedupeClient.cs` |
| Namespace `DedupeWaterfall.Lenders.CV` | `DedupeWaterfall.Lenders.NewLender` |

---

## Step 5 — Update `LenderId` and `LenderCode` Constants

In `Workers/LenderDedupeWorker.cs`, update the two constants at the top of the class:

```csharp
private const int LenderId = 200;       // ← your new lender_id
private const string LenderCode = "NEWLENDER";  // ← your lender_code
```

In `Program.cs`, update the consumer group ID:

```csharp
GroupId = "lender-200-group",   // ← matches lender_id
ClientId = "lender-200-consumer"
```

---

## Step 6 — Implement `NewLenderDedupeClient.cs`

Replace the contents of `Services/NewLenderDedupeClient.cs`:

```csharp
public class NewLenderDedupeClient : ILenderDedupeClient
{
    public int LenderId => 200;
    public string LenderCode => "NEWLENDER";

    // ...constructor injecting HttpClient, IConfiguration, ILogger...

    public async Task<LenderDedupeResult> CheckDedupeAsync(
        LeadRequestMessage request, CancellationToken ct)
    {
        var payload = new
        {
            guser_id = request.GuserId,
            mobile   = request.Mobile,
            pan      = request.Pan
        };

        var response = await _httpClient.PostAsJsonAsync(_dedupeEndpoint, payload, ct);
        var rawResponse = await response.Content.ReadAsStringAsync(ct);

        if (!response.IsSuccessStatusCode)
            throw new LenderApiException(LenderId, $"NewLender HTTP {(int)response.StatusCode}", (int)response.StatusCode);

        using var doc = JsonDocument.Parse(rawResponse);

        // ↓ Map the lender's specific approval field and value:
        //   e.g. NewLender returns { "status": "ELIGIBLE" } for approved leads
        var status = doc.RootElement.TryGetProperty("status", out var s) ? s.GetString() : null;
        var isApproved = status == "ELIGIBLE";  // ← adjust to match actual API contract

        return new LenderDedupeResult { IsApproved = isApproved, RawResponse = rawResponse };
    }
}
```

**Document what `isApproved` maps to** in a comment so the next developer knows the contract:
```csharp
// NewLender approval field:  "status" == "ELIGIBLE"
// NewLender rejection value: anything else (e.g. "INELIGIBLE", "DUPLICATE")
```

---

## Step 7 — Update `appsettings.json`

```json
{
  "ConnectionStrings": {
    "AzureSql": "...",
    "Redis":    "..."
  },
  "Kafka": {
    "BootstrapServers": "YOUR_VM_IP:9094",
    "ClientId": "lender-200-consumer"
  },
  "Lender": {
    "Id":              200,
    "Code":            "NEWLENDER",
    "ApiBaseUrl":      "https://api.newlender.com",
    "DedupeEndpoint":  "/v1/dedupe",
    "TimeoutSeconds":  30
  }
}
```

---

## Step 8 — Verify the Consumer Group

Confirm the consumer group in `Program.cs` matches the pattern `lender-{lenderId}-group`:

```csharp
GroupId = "lender-200-group",
```

This ensures no consumer group collision with existing lenders (KreditBee=`lender-75-group`, Zype=`lender-145-group`, CV=`lender-77-group`).

---

## Step 9 — Add Project to Solution

```bash
dotnet sln DedupeWaterfall.sln add src/DedupeWaterfall.Lenders.NewLender/DedupeWaterfall.Lenders.NewLender.csproj
```

Build to verify:

```bash
dotnet build DedupeWaterfall.sln
```

---

## Step 10 — Deploy the New Console App to VM

1. Publish the new project:
   ```bash
   dotnet publish src/DedupeWaterfall.Lenders.NewLender \
     -c Release -o /deploy/lender-newlender
   ```

2. Copy to your VM and register as a systemd service (or Windows Service):
   ```bash
   # Example systemd unit: /etc/systemd/system/dedupe-lender-newlender.service
   [Unit]
   Description=DedupeWaterfall Lender NewLender Consumer

   [Service]
   WorkingDirectory=/opt/dedupe/lender-newlender
   ExecStart=/opt/dedupe/lender-newlender/DedupeWaterfall.Lenders.NewLender
   Restart=always
   RestartSec=10

   [Install]
   WantedBy=multi-user.target
   ```

3. Start the service:
   ```bash
   sudo systemctl daemon-reload
   sudo systemctl enable dedupe-lender-newlender
   sudo systemctl start dedupe-lender-newlender
   ```

---

## Summary of Changes Needed

| Component | Change Required |
|---|---|
| `lender_master_config` (SQL) | Insert new row |
| Kafka | Create `dedupe.{id}.request` and `.dlq` topics |
| SQL | Create `{lendercode}_dedupe_result` table |
| New project | Copy from CV, update constants and client |
| `appsettings.json` | Update Lender section |
| Deploy | Publish and start on VM |
| **Orchestrator** | ✅ No change needed |
| **BlobFunction** | ✅ No change needed |
| **Core** | ✅ No change needed |
| **Data** | ✅ No change needed |
