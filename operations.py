from sqlalchemy import text

def insert_warehouses(engine):

    data = [
        {"name": "Warsaw Hub", "address": "Logistics Street 1", "city": "Warsaw"},
        {"name": "Berlin Hub", "address": "Industriestrasse 4", "city": "Berlin"},
        {"name": "Prague Hub", "address": "Cargo Road 12","city": "Prague"},
        {"name": "Vienna Hub", "address": "Transportplatz 2", "city": "Vienna"},
        {"name": "Budapest Hub", "address": "Depot 8", "city": "Budapest"}
        ]

    stmt = text("""INSERT INTO warehouses(name, address, city)
        VALUES (:name, :address, :city)
        """)

    with engine.begin() as conn:
        conn.execute(stmt, data)
            
            
def insert_customers(engine):
    customers = [
        {"name": "TechCore Solutions", "industry": "Technology"},
        {"name": "GreenLeaf Logistics", "industry": "Transportation"},
        {"name": "Global Retail Group", "industry": "Retail"},
        {"name": "Alpha Manufacturing", "industry": "Manufacturing"},
        {"name": "Stellar Health Systems", "industry": "Healthcare"},
        {"name": "Everest Financial", "industry": "Finance"},
        {"name": "EcoBuild Construction", "industry": "Construction"},
        {"name": "BlueWave Media", "industry": "Marketing"}
        ]

    stmt = text("""INSERT INTO customers(name, industry)
            VALUES (:name, :industry)
            """)

    with engine.begin() as conn:
        conn.execute(stmt, customers)

def insert_shipments(db_engine, finished):

    inserted_shipments = []

    stmt = text("""INSERT INTO shipments(customer_id, created_at, warehouse_id, planned_delivery_date, actual_delivery_date, status)
            VALUES (:customer_id, :created_at, :warehouse_id, :planned_delivery_date, :actual_delivery_date, :status)
                RETURNING shipment_id
            """)
    
    with db_engine.begin() as conn:
        for shipment in finished:
            result = conn.execute(stmt, shipment)
            shipment_id = result.scalar()
            shipment["shipment_id"] = shipment_id
            inserted_shipments.append(shipment)

    return inserted_shipments

def insert_invoices(db_engine, invoices):

    invoices = [
    dict(
        shipment_id=shipment_id,
        amount=amount,
        invoice_type=invoice_type,
        parent_invoice_id=parent_invoice_id
    )
    for shipment_id, amount, invoice_type, parent_invoice_id in invoices
    ]
    
    normal_invoices = [i for i in invoices if i["invoice_type"] == "NORMAL"]
    correction_invoices = [i for i in invoices if i["invoice_type"] == "CORRECTION"]

    normal_invoice_map = {}

    try:
        stmt = text("""INSERT INTO invoices(shipment_id, amount, invoice_type, parent_invoice_id)
            VALUES (:shipment_id, :amount, :invoice_type, :parent_invoice_id)
                    RETURNING invoice_id
            """)
        
        with db_engine.begin() as conn:
            for invoice in normal_invoices:
                result = conn.execute(stmt, invoice)
                invoice_id = result.scalar()
                normal_invoice_map[invoice["shipment_id"]] = invoice_id
            
            for invoice in correction_invoices:
                invoice["parent_invoice_id"] = normal_invoice_map[invoice["shipment_id"]]
                conn.execute(stmt, invoice)
    
    except Exception as e: 
        print(f"Wystąpił błąd: {e}")