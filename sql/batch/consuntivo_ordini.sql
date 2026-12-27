-- Ingresso ODBC per il consuntivo autonomo. Il taglio parametrico è esclusivo.
SET NOCOUNT ON;
DECLARE @taglio datetimeoffset(6) = CONVERT(datetimeoffset(6), ?), @id bigint;
EXEC batch.CalcolaConsuntivo @fino_a_utc=@taglio, @id=@id OUTPUT;
SELECT id_consuntivo, ordini FROM batch.esecuzioni_consuntivo WHERE id_consuntivo=@id;
