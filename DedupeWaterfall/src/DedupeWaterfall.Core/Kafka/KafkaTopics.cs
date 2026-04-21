namespace DedupeWaterfall.Core.Kafka;

public static class KafkaTopics
{
    public const string LenderResult = "dedupe.lender.result";
    public const string WaterfallEvents = "dedupe.waterfall.events";
    public const string MisInbound = "dedupe.mis.inbound";
    public static string LenderRequest(int lenderId) => $"dedupe.{lenderId}.request";
    public static string LenderDlq(int lenderId) => $"dedupe.{lenderId}.request.dlq";
    public const string LenderResultDlq = "dedupe.lender.result.dlq";
}
