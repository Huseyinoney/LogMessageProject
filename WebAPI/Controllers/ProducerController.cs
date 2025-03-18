
//using Business.abstracts;
//using DataAccess.Dto;
//using DataAccess.Dto.BaseLog;
//using Microsoft.AspNetCore.Mvc;
//using System.Collections.Concurrent;

//namespace WebAPI.Controllers
//{
//    [Route("api/[controller]")]
//    [ApiController]
//    public class ProducerController : ControllerBase
//    {
//        private readonly IBlockingCollection<BaseLogDTO> _blockingCollection;
//        public ProducerController(IBlockingCollection<BaseLogDTO> blockingCollection)
//        {
//            this._blockingCollection = blockingCollection;
//        }

//        [HttpPost("error")]
//        public async Task Post([FromBody] ErrorLogDTO errorLogDTO)
//        {
//          await _blockingCollection.AddCollection(errorLogDTO);
//        }
//        [HttpPost("event")]
//        public async Task Post([FromBody] EventLogDTO eventLogDTO)
//        {
//            await _blockingCollection.AddCollection(eventLogDTO);
//        }
//        [HttpPost("alarm")]
//        public async Task Post([FromBody] AlarmLogDTO alarmLogDTO)
//        {
//            await _blockingCollection.AddCollection(alarmLogDTO);
//        }
//        [HttpPost("information")]
//        public async Task Post([FromBody] InformationLogDTO ınformationLogDTO)
//        {
//            await _blockingCollection.AddCollection(ınformationLogDTO);
//        }
//        [HttpPost("warning")]
//        public async Task Post([FromBody] WarningLogDTO warningLogDTO)
//        {
//            await _blockingCollection.AddCollection(warningLogDTO);
//        }
//    }
//}

using Business.abstracts;
using DataAccess.Dto.BaseLog;
using DataAccess.Dto;
using Microsoft.AspNetCore.Mvc;

[Route("api/[controller]")]
[ApiController]
public class ProducerController : ControllerBase
{
    private readonly IBlockingCollection<BaseLogDTO> _blockingCollection;
    private readonly IKafkaTopicValidator _kafkaTopicValidator;

    public ProducerController(IBlockingCollection<BaseLogDTO> blockingCollection, IKafkaTopicValidator kafkaTopicValidator)
    {
        _blockingCollection = blockingCollection;
        _kafkaTopicValidator = kafkaTopicValidator;
    }

    [HttpPost("error")]
    public async Task<IActionResult> PostError([FromBody] ErrorLogDTO errorLogDTO)
    {
        return await ValidateAndProcessLog(errorLogDTO, "Error");
    }

    [HttpPost("event")]
    public async Task<IActionResult> PostEvent([FromBody] EventLogDTO eventLogDTO)
    {
        return await ValidateAndProcessLog(eventLogDTO, "Event");
    }

    [HttpPost("alarm")]
    public async Task<IActionResult> PostAlarm([FromBody] AlarmLogDTO alarmLogDTO)
    {
        return await ValidateAndProcessLog(alarmLogDTO, "Alarm");
    }

    [HttpPost("information")]
    public async Task<IActionResult> PostInformation([FromBody] InformationLogDTO informationLogDTO)
    {
        return await ValidateAndProcessLog(informationLogDTO, "Information");
    }

    [HttpPost("warning")]
    public async Task<IActionResult> PostWarning([FromBody] WarningLogDTO warningLogDTO)
    {
        return await ValidateAndProcessLog(warningLogDTO, "Warning");
    }

    // 🔹 Genel metot: Doğrulama yapar ve log'u kuyruğa ekler
    private async Task<IActionResult> ValidateAndProcessLog(BaseLogDTO log, string expectedMessageType)
    {
        try
        {
            // MessageType doğrulama
            if (log.MessageType != expectedMessageType)
            {
                return BadRequest(new { message = $"Invalid MessageType. Expected {expectedMessageType}, but got {log.MessageType}" });
            }

            // Kafka topic doğrulama
            if (!_kafkaTopicValidator.IsValidKafkaTopicName(log.MessageSource, out string errorMessage))
            {
                return BadRequest(new { message = $"Invalid topic name: {log.MessageSource}", error = errorMessage });
            }

            // Kuyruğa ekleme
            await _blockingCollection.AddCollection(log);
            return Ok(new { message = $"{log.MessageType} log successfully processed." });
        }
        catch (Exception ex)
        {
            return StatusCode(500, new { message = "Internal server error", details = ex.Message });
        }
    }
}
