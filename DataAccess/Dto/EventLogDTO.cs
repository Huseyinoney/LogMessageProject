using DataAccess.Dto.BaseLog;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Text.Json.Serialization;
using System.Threading.Tasks;

namespace DataAccess.Dto
{
    public class EventLogDTO : BaseLogDTO
    {
        [JsonPropertyName("sourceIP")]
        public string SourceIP { get; set; }

        [JsonPropertyName("destinationName")]
        public string DestinationName { get; set; }

        [JsonPropertyName("destinationIP")]
        public string DestinationIP { get; set; }
    }
}
