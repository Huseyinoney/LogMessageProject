using System.Text.Json.Serialization;

namespace DataAccess.Dto.BaseLog
{
    public class BaseLogDTO
    {
        [JsonIgnore]
        public Guid MessageID { get; set; } = Guid.NewGuid();
        public string MessageSource { get; set; }
        public string MessageContent { get; set; }
        public string MessageType { get; set; }
        public DateTime DateTime { get; set; }
    }
}