-- Adım 1: Haftalık tablo

CREATE OR REPLACE TABLE lake.gold.kopru_haftalik
USING iceberg
AS
SELECT
    b.kopru,
    b.tarih,
    b.saat,
    b.ort_arac,
    g.ort_arac AS gecen_hafta,
    round(b.ort_arac - g.ort_arac, 1) AS fark
FROM lake.gold.kopru_saatlik b
JOIN lake.gold.kopru_saatlik g
    ON b.kopru = g.kopru
    AND b.saat = g.saat
    AND g.tarih = date_sub(b.tarih, 7);

-- Adım 2: Bakım ekibinin sorusu

SELECT
    kopru,
    round(avg(abs(fark)), 1) AS ort_oynama
FROM lake.gold.kopru_haftalik
WHERE saat = 3
GROUP BY kopru
ORDER BY ort_oynama DESC;

-- Performans Notu

-- 1. Spark hangi join yöntemini seçti ve neden?
-- Cevap: Spark BroadcastHashJoin yöntemini seçmiştir.
-- Gold tablosu 40083 satırdan ve 208.1 KB boyutunda tek
-- dosyadan oluşmaktadır. Tablo küçük olduğu için sağ taraf
-- belleğe yayınlanarak shuffle maliyeti azaltılmıştır.

-- 2. Tablo kaç dosyadan oluşuyor? Partition ekler miydiniz?
-- Cevap: Haftalık tablo 259.6 KB boyutunda tek dosyadan
-- oluşmaktadır. Partition eklemezdim. Küçük bir tabloyu
-- bölümlere ayırmak çok sayıda küçük dosya oluşturabilir.
-- Bu durum dosya açma ve metadata maliyetlerini artırarak
-- performansı olumsuz etkileyebilir.

-- 3. Hangi köprüde geçen haftanın gece trafiğine en az güvenilebilir?
-- Cevap: Yavuz Sultan Selim Köprüsü. Gece saat 03.00'te
-- haftalık mutlak trafik farkının ortalaması 13.1 ile
-- diğer köprülerden daha yüksektir.
