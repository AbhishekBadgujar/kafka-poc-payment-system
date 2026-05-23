# kafka-poc-payment-system
The scenario: a producer fires payment events tagged by user_id. Consumers process them (simulating database writes with intentional latency), commit offsets manually, and you can spin up/kill consumers to observe rebalancing and lag behavior.
