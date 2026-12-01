using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace DataAccess.Dto
{
    public class HealthCheckResult
    {
        public bool Kafka { get; set; }
        public bool Elasticsearch { get; set; }
        public bool Kibana { get; set; }
        public bool Logstash { get; set; }

        public string Status =>
            Kafka && Elasticsearch && Kibana && Logstash
                ? "Healthy"
                : "Degraded";

        public DateTime Timestamp { get; set; }
    }
}
