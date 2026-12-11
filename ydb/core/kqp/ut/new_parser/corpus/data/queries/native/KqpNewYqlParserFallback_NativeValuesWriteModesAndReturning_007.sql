UPSERT INTO w (id,value) VALUES (1,'changed') RETURNING id,value,extra;
