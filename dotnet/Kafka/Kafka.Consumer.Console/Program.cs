using Microsoft.Extensions.Hosting;
using Kafka.Consumer.Console;
using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;

IHost host = Host.CreateDefaultBuilder(args)
    .ConfigureServices(services=>{
        services.AddHostedService<ConsumerService>();
        }).Build();

    await host.RunAsync();