using Newtonsoft.Json;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading.Tasks;

namespace DataAccess.Dto
{
    public  class ProducerDto
    {
        public string message { get; set; } = string.Empty;

        public string topic { get; set; } = string.Empty;

        public string type { get; set; } = string.Empty;

        public long id { get; set; }
    }
}
