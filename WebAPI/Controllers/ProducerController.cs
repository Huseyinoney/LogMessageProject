using Business.abstracts;
using Business.concreate;
using DataAccess.Dto;
using DataAccess.Dto.BaseLog;
using Microsoft.AspNetCore.Http.HttpResults;
using Microsoft.AspNetCore.Mvc;

[Route("api/[controller]")]
[ApiController]
public class ProducerController : ControllerBase
{
    private readonly IBlockingCollection<BaseLogDTO> _blockingCollection;
    private readonly IKafkaTopicValidator _kafkaTopicValidator;
    //private readonly IKafkaMetadataService _kafkaMetadataService;
    //private readonly IElasticHealthService _elasticHealthService;
    //private readonly IKibanaHealthService _kibanaHealthService;
    //private readonly ILogstashHealthService _logstashHealthService;
    private readonly IHealthStateService _healthStateService;

   

    public ProducerController(
     IBlockingCollection<BaseLogDTO> blockingCollection,
     IKafkaTopicValidator kafkaTopicValidator,
     IHealthStateService healthStateService
     //IKafkaMetadataService kafkaMetadataService,
     //IElasticHealthService elasticHealthService,
     //IKibanaHealthService kibanaHealthService,
     //ILogstashHealthService logstashHealthService)
     )
    {
        _blockingCollection = blockingCollection;
        _kafkaTopicValidator = kafkaTopicValidator;
        _healthStateService = healthStateService;
        //_kafkaMetadataService = kafkaMetadataService;
        //_elasticHealthService = elasticHealthService;
        //_kibanaHealthService = kibanaHealthService;
        //_logstashHealthService = logstashHealthService;
    }

    [HttpGet("health")]
    public IActionResult GetStateOfHealth()
    {
        var health = _healthStateService.Get();

        var result = new
        {
            status = health.Status,
            durationMs = 0,
            services = new
            {
                kafka = health.Kafka,
                elasticsearch = health.Elasticsearch,
                kibana = health.Kibana,
                logstash = health.Logstash
            },
            timestamp = health.Timestamp
        };

        return Ok(result);
    }




    //public async Task<IActionResult> GetStateOfHealth()
    //{
    //    var timeout = TimeSpan.FromSeconds(2);

    //    async Task<bool> SafeCheck(Func<Task<bool>> checkFunc)
    //    {
    //        try
    //        {
    //            var task = checkFunc();
    //            var completed = await Task.WhenAny(task, Task.Delay(timeout));

    //            if (completed != task)
    //                return false; // timeout

    //            return await task;
    //        }
    //        catch
    //        {
    //            return false;
    //        }
    //    }

    //    async Task<bool> SafeCheckSync(Func<bool> checkFunc)
    //    {
    //        try
    //        {
    //            return await Task.Run(checkFunc);
    //        }
    //        catch
    //        {
    //            return false;
    //        }
    //    }

    //    var sw = System.Diagnostics.Stopwatch.StartNew();

    //    var kafkaTask = SafeCheckSync(() => _kafkaMetadataService.IsKafkaAlive());
    //    var elasticTask = SafeCheck(() => _elasticHealthService.IsElasticAlive());
    //    var kibanaTask = SafeCheck(() => _kibanaHealthService.IsKibanaAlive());
    //    var logstashTask = SafeCheck(() => _logstashHealthService.IsLogstashAlive());

    //    await Task.WhenAll(kafkaTask, elasticTask, kibanaTask, logstashTask);

    //    var kafka = kafkaTask.Result;
    //    var elastic = elasticTask.Result;
    //    var kibana = kibanaTask.Result;
    //    var logstash = logstashTask.Result;

    //    sw.Stop();

    //    var result = new
    //    {
    //        status = (kafka && elastic && kibana && logstash) ? "Healthy" : "Degraded",
    //        durationMs = sw.ElapsedMilliseconds,
    //        services = new
    //        {
    //            kafka,
    //            elasticsearch = elastic,
    //            kibana,
    //            logstash
    //        },
    //        timestamp = DateTime.UtcNow
    //    };

    //    return StatusCode(200, result);
    //}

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
            return Ok(new { message = $"{log.MessageType} log successfully processed." });
        }
        catch (Exception ex)
        {
            return StatusCode(500, new { message = "Internal server error", details = ex.Message });
        }
    }
}