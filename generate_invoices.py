import random

def generate_invoices(inserted_shipments):
    delivered_shipments = [shipment["shipment_id"] for shipment in inserted_shipments]
    invoices = []


    for shipment_id in delivered_shipments:
        amount = random.randint(500, 3000)
        has_correction = random.random() < 0.15
        if has_correction:
            correction_value = amount * random.uniform(0.05, 0.2)
            normal_amount = amount + correction_value
            correction_amount = -correction_value
                
            invoices.append((shipment_id, normal_amount, "NORMAL", None)) 
            invoices.append((shipment_id, correction_amount, "CORRECTION", shipment_id))
            
        else:
            invoices.append((shipment_id, amount, "NORMAL", None))

    return invoices 
