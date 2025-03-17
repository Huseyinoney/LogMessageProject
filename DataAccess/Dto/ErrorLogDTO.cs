using DataAccess.Dto.BaseLog;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace DataAccess.Dto
{
    public class ErrorLogDTO : BaseLogDTO
    {
        public string ErrorType { get; set; }
        public string HardwareIP { get; set; }
    }
}
