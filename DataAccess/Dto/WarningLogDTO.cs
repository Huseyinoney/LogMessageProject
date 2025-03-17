using DataAccess.Dto.BaseLog;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace DataAccess.Dto
{
    public class WarningLogDTO : BaseLogDTO
    {
        public string WarningType { get; set; }
        public string HardwareIP { get; set; }
    }
}
