using Business.abstracts;
using DataAccess.Dto.BaseLog;
using DataAccess.Dto;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Http.HttpResults;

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

    [HttpGet("health")]
    public  IActionResult GetStateOfHealth()
    {
        return StatusCode(200, new {Status = true});
    }

    //KRİTİK LOGLAR NE YAPILACAK BUNU DAHA SONRA SOR UNUTMA
    [HttpPost("error")]
    public async Task<IActionResult> PostError([FromBody] ErrorLogDTO errorLogDTO)
    {
        if (errorLogDTO.MessageSourceType == "Hardware" || errorLogDTO.MessageSourceType == "Software")
        {
            return await ValidateAndProcessLog(errorLogDTO, "Error");
        }
        return BadRequest(new { message = $"Invalid ErrorType. Expected {"Hardware or Software"}, but got {errorLogDTO.MessageSourceType}" });
    }
    [HttpPost("adalet")]
    public async Task<IActionResult> PostError()
    {

        return StatusCode(400);
    }


    [HttpPost("event")]
    public async Task<IActionResult> PostEvent([FromBody] EventLogDTO eventLogDTO)
    {
        return await ValidateAndProcessLog(eventLogDTO, "Event");
    }

    [HttpPost("alarm")]
    public async Task<IActionResult> PostAlarm([FromBody] AlarmLogDTO alarmLogDTO)
    {
        if (alarmLogDTO.MessageSourceType == "Hardware" || alarmLogDTO.MessageSourceType == "Software")
        {
            return await ValidateAndProcessLog(alarmLogDTO, "Alarm");
        }
        return BadRequest(new { message = $"Invalid AlarmType. Expected {"Hardware or Software"}, but got {alarmLogDTO.MessageSourceType}" });
    }

    [HttpPost("information")]
    public async Task<IActionResult> PostInformation([FromBody] InformationLogDTO informationLogDTO)
    {
        return await ValidateAndProcessLog(informationLogDTO, "Information");
    }

    [HttpPost("warning")]
    public async Task<IActionResult> PostWarning([FromBody] WarningLogDTO warningLogDTO)
    {
        if (warningLogDTO.MessageSourceType == "Hardware" || warningLogDTO.MessageSourceType == "Software")
        {
            return await ValidateAndProcessLog(warningLogDTO, "Warning");
        }
        return BadRequest(new { message = $"Invalid WarningType. Expected {"Hardware or Software"}, but got {warningLogDTO.MessageSourceType}" });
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
            return Ok(new { message = $"{log.MessageType} log successfully processed."});
        }
        catch (Exception ex)
        {
            return StatusCode(500, new { message = "Internal server error", details = ex.Message });
        }
    }
}