namespace RacingProcessor.Config;

public class KafkaConfig
{
    public string BootstrapServers { get; set; } = "localhost:9092";
    public string GroupId { get; set; } = "racing-processor";
    public string ConsumerTopics { get; set; } = "racing-events,pilot-events,motorcycle-events";
    public int MaxPollRecords { get; set; } = 100;
    public int SessionTimeoutMs { get; set; } = 30000;
    public string AutoOffsetReset { get; set; } = "earliest";
}