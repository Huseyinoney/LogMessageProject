using Business.abstracts;
using DataAccess.Dto;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Business.concreate
{
    public class HealthStateService : IHealthStateService
    {
        private HealthCheckResult _current = new()
        {
            Kafka = false,
            Elasticsearch = false,
            Kibana = false,
            Logstash = false,
            Timestamp = DateTime.UtcNow
        };

        public HealthCheckResult Get()
        {
            return Volatile.Read(ref _current);
        }

        public void Update(HealthCheckResult result)
        {
            Volatile.Write(ref _current, result);
        }
    }
}
