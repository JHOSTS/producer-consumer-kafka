using Kafka.Producer.API;
using Microsoft.AspNetCore.Mvc; // Corrige CS0246 para FromServices/FromQuery
using Kafka.Producer.API.Models;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSingleton<ProducerService>(); // Use a single shared instance (thread-safe, reused for all requests)
builder.Services.AddScoped<ProducerService>(); // Use one instance per request scope (common for services that use DbContext)
var app = builder.Build();

app.MapPost("/", async ([FromServices] ProducerService service, [FromBody] PessoaModel pessoa) =>
{
    return await service.SendMessage(pessoa); // Corrige CS1998: adiciona await
});

app.MapGet("/", () => "Hello World!");

app.Run();
    