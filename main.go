package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"gopkg.in/yaml.v2"
)

type Config struct {
	Brokers  string `yaml:"brokers"`
	User     string `yaml:"user"`
	Password string `yaml:"password"`
}

func main() {
	configPath := flag.String("config", "config.yaml", "Path to a YAML configuration file")
	userFlag := flag.String("user", "user", "Username for SCRAM authentication")
	passwordFlag := flag.String("password", "password", "Password for SCRAM authentication")
	brokersFlag := flag.String("brokers", "localhost:9092", "Comma-separated list of Kafka broker addresses")
	flag.Parse()

	config := Config{
		Brokers:  *brokersFlag,
		User:     *userFlag,
		Password: *passwordFlag,
	}

	if *configPath != "" {
		yamlFile, err := os.ReadFile(*configPath)
		if err != nil {
			log.Fatalf("Failed to read config file: %v", err)
		}

		err = yaml.Unmarshal(yamlFile, &config)
		if err != nil {
			log.Fatalf("Failed to unmarshal config: %v", err)
		}
	}

	if *userFlag != "user" {
		config.User = *userFlag
	}
	if *passwordFlag != "password" {
		config.Password = *passwordFlag
	}
	if *brokersFlag != "localhost:9092" {
		config.Brokers = *brokersFlag
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(strings.Split(config.Brokers, ",")...),
		kgo.SASL(plain.Auth{
			User: config.User,
			Pass: config.Password,
		}.AsMechanism()),
	}

	client, err := kgo.NewClient(opts...)
	if err != nil {
		log.Fatalf("Failed to create client: %v", err)
	}
	defer client.Close()

	admClient := kadm.NewClient(client)
	defer admClient.Close()

	users, err := admClient.DescribeUserSCRAMs(context.Background())
	if err != nil {
		log.Fatalf("Failed to describe user SCRAMs: %v", err)
	}

	fmt.Println("List of all SCRAM users:")
	for _, u := range users {
		fmt.Printf("- User: '%s'\n", u.User)
		for _, cred := range u.CredInfos {
			fmt.Printf("  - Mechanism: %s\n", cred.Mechanism)
			fmt.Printf("  - Iterations: %v\n", cred.Iterations)
		}
	}
}
