# Yüzüklerin Efendisi: Demo Video Senaryosu

Bu rehber, projenizin sunum videosunu (demonstration) çekerken adım adım ne yapmanız gerektiğini gösterir. İki tarayıcı penceresi açın (biri Player 1/Free Peoples, diğeri Player 2/Shadow) ve bunları yan yana koyarak videoyu kaydedin.

---

## Hazırlık ve Genel Tanıtım (2-3 Dakika)
1. **Sistemin Başlatılması:**
   - Terminalde `docker-compose ps` yazarak tüm servislerin (Zookeeper, Kafka, Schema Registry, Akka-Node 1, 2 ve 3) çalıştığını gösterin.
   - Her iki browser ekranında da oyunu yenileyin ve **"Start Game"** butonuna basarak sistemin temiz bir şekilde kalktığını gösterin.
2. **Genel Akışın Gösterilmesi:**
   - Haritanın iki tarayıcıda da aynı anda senkronize olduğunu gösterin.
   - Her iki oyuncu için sıradan bir hamle yapıp (örneğin Frodo'yu Shire'dan Bree'ye, bir Ork'u Isengard'dan Rohan'a göndermek) **"End Turn"** butonlarına basın.
   - Turun işlenip iki tarafta da sayaçların (Turn) 1 arttığını ve birimlerin hareket ettiğini gösterin.

---

## Scenario 1 — Information Hiding (Bilgi Gizleme) (Turn 4 ve Sonrası)
*Kural: Yüzük Taşıyıcısı 4. tura kadar tespit edilemez (hidden-until-turn=3). Tespit edildiğinde de konum bilgisi sadece Karanlık Taraf'a gider.*

1. **Ön Hazırlık:**
   - Turu hızlıca ilerleterek (her iki taraftan End Turn diyerek) Turn 4'e gelin.
2. **Hamleler:**
   - **Light Side (Free Peoples):** Frodo'yu (`ring-bearer`) `weathertop` (Fırtınabaşı) bölgesine hareket ettirme emri verin.
   - **Dark Side (Shadow):** `witch-king` birimini `bree` bölgesine hareket ettirme emri verin. (Bree ile Weathertop arası 1 birim mesafedir, Witch-King'in görüş mesafesi 2'dir).
3. **Turn Sonlandırma & Sonuç:**
   - Her iki taraftan **"End Turn"** yapın.
   - **Gözlem (Video):**
     - Dark Side ekranında, etkinlik loglarına (Event Log) Yüzük Taşıyıcısının tespit edildiğine dair `RingBearerSpotted` uyarısının düştüğünü gösterin.
     - Light Side ekranında sadece `RingBearerMoved` (başarılı hareket) mesajının göründüğünü vurgulayın. Light side'a "Tespit edildi" mesajı gitmez.
   - **Postman / Tarayıcı Ağ Sekmesi (Network):**
     - Dark Side tarayıcısında `F12`'ye (Geliştirici Seçenekleri) basıp Ağ (Network) sekmesinde gelen `WorldStateSnapshot` verisine tıklayın.
     - `ringBearer` objesini açıp, Karanlık tarafın state'inde `trueRegion` bilgisinin Boş (gizlenmiş) olduğunu ancak `exposed: true` olduğunu gösterin.

---

## Scenario 2 — Maia Dispatch and Path Mechanics (Yol ve Büyü Mekanikleri)
*Kural: Aynı büyücü yeteneği konfigürasyon dosyasına göre farklı etki eder. Koruma (Guard) olan yere Nazgul blok koyamaz.*

1. **Maia Yetenekleri (Gandalf ve Saruman):**
   - **Light Side:** Gandalf'ı seçin ve `MAIA_ABILITY` emrini tıklayın. Target olarak kapalı veya normal bir yol (Örn: `moria-lothlorien`) seçin.
   - **Dark Side:** Saruman'ı seçin ve `MAIA_ABILITY` emrini tıklayın. Target olarak `fords-of-isen-edoras` veya başka bir yol seçin.
   - Her iki taraftan **End Turn** yapın.
   - **Sonuç:** Gandalf'ın yolunun `TEMPORARILY_OPEN` (örneğin UI'da Mavi) olarak değiştiğini, Saruman'ınkinin ise `CORRUPTED` (Tamamen yok edilmiş/kullanılamaz) olduğunu açıklayın (Loglardan da `PathStatusChanged` olaylarını gösterin).
   - 2 tur boyunca rastgele hamlelerle tur atlayın ve 2 tur sonunda Gandalf'ın açtığı yolun eski haline geri döndüğünü (revert) gösterin.

2. **Koruma (Fellowship Guard) ve Nazgul Bloku:**
   - **Light Side:** `fellowship-guard` birimini `lothlorien` bölgesine taşıyın (veya orada tutun).
   - **Dark Side:** Bir Nazgul birimini seçin ve `BLOCK_PATH` emri verin, hedef olarak `lothlorien-emyn-muil` yolunu seçin.
   - **End Turn** yapın.
   - **Sonuç:** Loglarda "Nazgul block failed because guard is present" veya ilgili hatanın döndüğünü/bloğun geçersiz olduğunu, yolun hala açık kaldığını gösterin.

---

## Hızlı Oyun Bitişi Senaryosu (Custom Fast-End Scenario)
*Bu kendi eklediğimiz senaryo ile oyunun nasıl bittiğini göstereceğiz.*

1. Tarayıcıdan "Start Game" butonuna basarak sistemi sıfırlayın.
2. 3. Tura kadar boş hamlelerle ilerleyin (hidden-until-turn kuralını geçmek için).
3. 4. Turda Frodo'yu ve Witch-King'i aynı bölgeye (Örneğin `bree`'ye) getirecek `MOVE_UNIT` emirleri verin.
4. **End Turn** deyin.
5. **Sonuç:** `GameOver` (Oyun Bitti) mesajının yayınlandığını ve "Ring Bearer Captured - Winner: SHADOW" sonucunun her iki ekranda da devasa bir alert veya UI log ile çıktığını gösterin. (Burada Akka WorldStateActor oyunun bittiğine hükmetti).

---

## Scenario 3 — Fault Tolerance and Exactly-Once (Hata Toleransı)
*Kural: Akka Node çöktüğünde sistemin durumu kaybetmeden toparlanması ve Exactly-Once prensibinin ispatı.*

1. Yeni bir "Start Game" ile oyunu başlatın.
2. Birkaç tur oynayın. 
3. Frodo'yu (hızlıca veya konsoldan/Postman'den api ile) `mount-doom` bölgesine kadar getirin.
4. **Light Side:** Frodo için `DESTROY_RING` (Yüzüğü Yok Et) emrini gönderin.
5. **Terminal Aksiyonu:** Tam bu emri gönderdikten *hemen sonra* (End Turn'e bastığınız anda veya hemen öncesinde), terminali açıp hızlıca şu komutu çalıştırın:
   `docker stop akka-node-2` (Veya aktif olan node).
6. **Beklenen Gözlem:** Terminalde diğer Node'ların loglarını açın (`docker logs akka-node-1 -f`). Akka'nın **Shard Rebalance** (Node düştüğü için Actor'leri diğer Node'a taşıması) işlemini yaptığını, hiçbir hatanın olmadığını gösterin.
7. Node kapalıyken oyunun halen çalıştığını, Yüzük Yok Edildi (`GameOver - Winner: FREE_PEOPLES`) mesajının sistemden sorunsuzca yayınlandığını gösterin.
8. Terminalde şu komutu yazarak Kafka mesajlarını dinleyin:
   `docker exec -it kafka kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic game.broadcast --from-beginning | grep GameOver`
9. **Sonuç:** Ekranda `GameOver` eventinin tam olarak **1 kez (Exactly Once)** basıldığını göstererek videoyu bitirin. System crash (Node çökmesi) yaşanmasına rağmen event duplication (çift mesaj basılması) veya veri kaybı olmamıştır.
