using DataAccess.Dto;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Business.abstracts
{
    public interface IBlockingCollection<T>
    {
       ValueTask AddCollection(ProducerDto producerDto);
        ValueTask<ProducerDto> DeleteFromCollection(CancellationToken cancellationToken);

       
        
    }
}
