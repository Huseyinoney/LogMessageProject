using DataAccess.Dto.BaseLog;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Text.Json.Serialization;
using System.Threading.Tasks;

namespace DataAccess.Dto
{
    public class WarningLogDTO : BaseLogDTO
    {

        [JsonPropertyName("warningType")]
        public string WarningType { get; set; }

        [JsonPropertyName("hardwareIP")]
        public string HardwareIP { get; set; }
    }
}
