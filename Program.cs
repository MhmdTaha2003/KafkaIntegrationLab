using KafkaIntegrationLab.Services.Consumers;
using KafkaIntegrationLab.Services.Processing;
using KafkaIntegrationLab.Services.Producers;

var builder = WebApplication.CreateBuilder(args);

// Add services to the container.

builder.Services.AddControllers();
// Learn more about configuring OpenAPI at https://aka.ms/aspnet/openapi
builder.Services.AddOpenApi();


builder.Services.AddSingleton<KafkaProducer>();
builder.Services.AddSingleton<CardApplicationService>();
builder.Services.AddSingleton<CardApplicationEventHandler>();
builder.Services.AddSingleton<DeadLetterProducer>();
builder.Services.AddSingleton<CardApplicationEventProcessor>();


//hosted service for consuming messages from Kafka
builder.Services.AddHostedService<KafkaConsumer>();


var app = builder.Build();

// Configure the HTTP request pipeline.
if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

app.UseHttpsRedirection();

app.UseAuthorization();

app.MapControllers();

app.Run();
