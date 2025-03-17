using DataAccess.Dto.BaseLog;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace DataAccess.Dto
{
    public class EventLogDTO : BaseLogDTO
    {
       
        public string SourceIP { get; set; }
        public string DestinationName { get; set; }
        public string DestinationIP { get; set; }
    }
}
