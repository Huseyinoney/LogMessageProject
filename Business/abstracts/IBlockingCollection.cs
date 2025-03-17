using DataAccess.Dto;
using DataAccess.Dto.BaseLog;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Business.abstracts
{
    public interface IBlockingCollection<T> where T : BaseLogDTO , new() 
    {
       ValueTask AddCollection(T baseDto);
        ValueTask<T> DeleteFromCollection(CancellationToken cancellationToken);
    }
}
