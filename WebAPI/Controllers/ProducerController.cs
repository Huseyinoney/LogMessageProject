
using Business.abstracts;
using DataAccess.Dto;
using DataAccess.Dto.BaseLog;
using Microsoft.AspNetCore.Mvc;
using System.Collections.Concurrent;

namespace WebAPI.Controllers
{
    [Route("api/[controller]")]
    [ApiController]
    public class ProducerController : ControllerBase
    {
        private readonly IBlockingCollection<BaseLogDTO> _blockingCollection;
        public ProducerController(IBlockingCollection<BaseLogDTO> blockingCollection)
        {
            this._blockingCollection = blockingCollection;
        }

        [HttpPost("error")]
        public async Task Post([FromBody] ErrorLogDTO errorLogDTO)
        {
          await _blockingCollection.AddCollection(errorLogDTO);
        }
        [HttpPost("event")]
        public async Task Post([FromBody] EventLogDTO eventLogDTO)
        {
            await _blockingCollection.AddCollection(eventLogDTO);
        }
        [HttpPost("alarm")]
        public async Task Post([FromBody] AlarmLogDTO alarmLogDTO)
        {
            await _blockingCollection.AddCollection(alarmLogDTO);
        }
        [HttpPost("information")]
        public async Task Post([FromBody] InformationLogDTO ınformationLogDTO)
        {
            await _blockingCollection.AddCollection(ınformationLogDTO);
        }
        [HttpPost("warning")]
        public async Task Post([FromBody] WarningLogDTO warningLogDTO)
        {
            await _blockingCollection.AddCollection(warningLogDTO);
        }
    }
}
