using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

namespace Kafka.Consumer.Console
{
    public class ParametersModel
    {
        public ParametersModel() 
        {
            BootstrapServers = "localhost:9091"; //hardcode para testes
            TopicName = "topic1";
            GroupId = "Group 1";
   
        }
        public string BootstrapServers { get; set; }
        public string TopicName { get; set; }
        public string GroupId { get; set; }
    }
}