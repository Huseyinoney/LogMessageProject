using System.Text.Json.Serialization;

namespace DataAccess.Dto.BaseLog
{
    public class BaseLogDTO
    {
        [JsonIgnore]
        public Guid MessageID { get; set; } = Guid.NewGuid();

        [JsonPropertyName("messageSource")]
        public string MessageSource { get; set; }

        [JsonPropertyName("messageContent")]
        public string MessageContent { get; set; }

        [JsonPropertyName("messageType")]
        public string MessageType { get; set; }

        [JsonPropertyName("dateTime")]
        public DateTime DateTime { get; set; }

        
    }
}