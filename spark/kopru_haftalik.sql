-- Oturum 6 | Ödev: bir hafta önceyle karşılaştırma
-- Bu dosyayı siz dolduruyorsunuz. Çalıştırma, terminalde depo kökünden:
--   bash oturumlar/06/spark.sh -f spark/kopru_haftalik.sql
-- Dosya kendi başına çalışır: ikinci kez çalıştığında aynı tabloyu verir.

-- Adım 1. lake.gold.kopru_haftalik tablosu
-- Kaynak: lake.gold.kopru_saatlik. Her köprü, gün ve saat için bir satır. Kolonlar:
--   kopru, tarih, saat, ort_arac  kaynak tablodaki gibi
--   gecen_hafta                   aynı köprüde, 7 gün önce, aynı saatteki ort_arac
--   fark                          ort_arac - gecen_hafta, bir ondalıkla
-- 7 gün önceki satırı olmayan satırlar tabloya girmez.
CREATE OR REPLACE TABLE lake.gold.kopru_haftalik
USING iceberg
AS
SELECT b.kopru,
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

-- Adım 2. Bakım ekibinin sorusu: gece 03.00'te trafiği haftadan haftaya en çok oynayan köprü
-- Her köprü için saat 3 satırlarında fark'ın mutlak değerinin ortalaması (abs), büyükten küçüğe.
SELECT kopru,
       round(avg(abs(fark)), 1) AS ort_oynama
FROM lake.gold.kopru_haftalik
WHERE saat = 3
GROUP BY kopru
ORDER BY ort_oynama DESC;

-- Performans notu. Her sorunun altındaki Cevap satırını doldurun; satırlar -- ile başlar.
-- 1. Spark Adım 1'deki join için hangi stratejiyi seçti? Planın hangi satırında gördünüz, neden bu stratejiyi seçti?
-- Cevap: Spark bu self-join için BroadcastHashJoin yöntemini seçti. EXPLAIN planındaki Physical Plan altında
-- BroadcastHashJoin ve BroadcastExchange satırları yer alıyor. lake.gold.kopru_saatlik.files sorgusuna göre
-- kaynak tablo tek dosya ve yaklaşık 209 KB boyutundadır; bu boyut Spark'ın 10 MB'lık otomatik broadcast
-- sınırının çok altında kaldığı için Spark veriyi shuffle etmek (SortMergeJoin) yerine belleğe yaymayı seçti.
-- 2. lake.gold.kopru_haftalik kaç dosyadan oluşuyor? Bu tabloya partition ekler miydiniz? Neden?
-- Cevap: lake.gold.kopru_haftalik.files çıktısına göre tablo 1 dosyadan oluşuyor ve boyutu yaklaşık 261 KB.
-- Bu tabloya kesinlikle partition eklemezdim. Uygulama 4'te görüldüğü gibi bu kadar küçük bir tabloyu tarihe göre
-- bölmek tek bir dosya yerine her gün için çok sayıda birkaç KB'lık dosya üretiyor (küçük dosya sorunu);
-- bu da dosya açma ve metadata yükünü artırarak yıl geneli sorgularını yavaşlatıyor. Partition ancak her bölümde
-- yüzlerce MB veri biriktiğinde anlamlıdır.
-- 3. Adım 2'nin sonucuna göre bakım ekibi geçen haftanın gece trafiğine hangi köprüde en az güvenebilir?
-- Cevap: En az güvenilebilecek köprü Yavuz Sultan Selim Köprüsü'dür. Saat 03.00 verilerinde haftadan haftaya
-- ortalama mutlak değişim 13.1 araç ile en yüksek bu köprüde ölçüldü (Haliç 7.2, 15 Temmuz Şehitler 6.0,
-- Fatih Sultan Mehmet 5.5, Galata 4.5). Gece trafiği en dalgalı köprü olduğu için bir önceki haftaya göre
-- planlama yaparken en yüksek risk burada oluşur.
