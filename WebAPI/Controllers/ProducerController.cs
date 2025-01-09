
using Business.abstracts;
using DataAccess.Dto;
using Microsoft.AspNetCore.Mvc;
using System.Collections.Concurrent;

namespace WebAPI.Controllers
{
    [Route("api/[controller]")]
    [ApiController]
    public class ProducerController : ControllerBase
    {
        private readonly IBlockingCollection<ProducerDto> _blockingCollection;
        public ProducerController(IBlockingCollection<ProducerDto> blockingCollection)
        {
            this._blockingCollection = blockingCollection;
        }

        [HttpPost]
        public async Task Post([FromBody] ProducerDto producerDto)
        {
          await _blockingCollection.AddCollection(producerDto);
        }
    }
}
