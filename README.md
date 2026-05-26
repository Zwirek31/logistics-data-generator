# Logistics Data Generator

1. Project overview

Python project that generates sample logistics data for a PostgreSQL database, runs a logistics simulation and contains simple analytics module. The system performs a daily simulation of the logistics process, including the creation of a shipment, its processing and delivery. It collects analytical data, calculates weekly KPIs and takes a snapshot of it, as well as creates alerts based on it.

2. Main goal

The main goal of the system is to create a semi-realistic logistics simulation where delays emerge from system behavior rather than random generation.

3. System architecture

generate_shipments

    ↓
simulation engine

    ↓
shipments persistence

    ↓
invoice generation

    ↓
KPI snapshots

    ↓
alert engine


4. Core concepts

Queue - the queue is expanded every day by new shipments created in the simulation process, which are then processed. Processed shipments are forwarded for delivery, while unprocessed ones remain in the queue until their "ready_at" time is reached.

Backlog - the backlog is created when demand on a given day exceeds the system's capacity. It is controlled by the demand pattern created in the system.

Capacity - system processing capacity that determines how many shipments can be processed per day. Can be changed at any time.

Ready_at - timestamp indicating when a shipment becomes ready for processing., which, together with capacity, determines whether the shipment proceeds to the delivery stage.

Planned vs actual delivery date - the system predicts two dates that are saved in the database. The planned delivery date is determined when the shipment is generated, and the actual delivery date is assigned once the shipment is processed and delivered by the simulation engine.

5. Analytics

Weekly KPI - based on the generated and processed data, the system calculates weekly measurable values, such as the number of shipments, weekly revenue and delay percentage. 

Revenue delta - percentage change in weekly revenue compared to the previous week. It is used to detect sudden drops or spikes in system performance.

Delay percentage - the number of delayed shipments in a given week in percentage terms. On this basis, an alert is created.

Alerts - there are two types of alerts, which indicate a decrease in revenue and a significant increase in delayed shipments. They are determined based on the alert_rules table in the database.

6. Tech stack
- Python
- SQLAlchemy
- Supabase (PostgreSQL)
- Pandas
