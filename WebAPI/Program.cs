using Business.abstracts;
using Business.concreate;
using DataAccess.Dto.BaseLog;
using WebAPI.APIBackgroundService;

var builder = WebApplication.CreateBuilder(args);

builder.WebHost.UseUrls(builder.Configuration.GetValue<string>("URLS"));

builder.Services.AddHttpClient();
builder.Services.AddControllers();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();
builder.Services.AddSingleton<IBlockingCollection<BaseLogDTO>, BlockingCollectionService>();
builder.Services.AddSingleton<IProducerService, ProducerService>();
builder.Services.AddSingleton<IKafkaMetadataService, KafkaMetadataService>();
builder.Services.AddSingleton<IKafkaTopicValidator, KafkaTopicValidator>();

builder.Services.AddHostedService<BlockingCollectionBackgroundService>();
builder.Services.AddCors(options =>
{
    options.AddPolicy(name: "CorsPolicy", builder =>
    {
        builder.WithOrigins().AllowAnyHeader().AllowAnyMethod().AllowCredentials();
    });
});
var app = builder.Build();
if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}
app.UseHttpsRedirection();
app.UseCors("CorsPolicy");
app.UseAuthorization();
app.MapControllers();
app.Run();
