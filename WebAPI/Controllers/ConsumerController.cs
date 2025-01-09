using Business.abstracts;
using Microsoft.AspNetCore.Mvc;

namespace WebAPI.Controllers
{
    [Route("api/[controller]")]
    [ApiController]
    public class ConsumerController : ControllerBase
    {
        private readonly IConsumerService consumerService;

        public ConsumerController(IConsumerService consumerService)
        {
            this.consumerService = consumerService;
        }

        [HttpGet]
        public ActionResult<List<string>> GetAllMessages()
        {
            return consumerService.ConsumerAsync();
        }
    }
}
