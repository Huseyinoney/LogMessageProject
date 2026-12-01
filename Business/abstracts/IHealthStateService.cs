using DataAccess.Dto;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Business.abstracts
{
    public interface IHealthStateService
    {
        public HealthCheckResult Get();
        public void Update(HealthCheckResult result);
    }
}
