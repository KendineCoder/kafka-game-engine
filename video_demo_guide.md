# 🎥 Yüzüklerin Efendisi (Ring of the Middle Earth) Canlı Sunum ve Video Çekim Rehberi

Bu belge, **Yüzüklerin Efendisi: Orta Dünya Savaşı** projesinin video sunumu ve canlı değerlendirilmesi için hazırlanmış eksiksiz bir rehberdir. Belgede sırasıyla; **3 ana canlı gösterim senaryosu (detaylı hamle listeleri ve zamanlamaları ile)**, **8 adet kritik Q&A (Soru-Cevap) sorusunun kod bazlı kesin yanıtları** ve **Proje Değerlendirme Kontrol Listesi (Dağıtık mimari, test işletimi ve rapor açıklamaları)** yer almaktadır.

---

## 📺 CANLI GÖSTERİM SENARYOLARI (VİDEO REHBERİ)

Sunum videosunu kaydederken veya eğitmen önünde demo yaparken ekranınızı ikiye bölün:
*   **Sol Pencere (Free Peoples - Light Side):** `http://localhost:8080/ui/index.html` (Free Peoples olarak bağlanın)
*   **Sağ Pencere (Shadow - Dark Side):** `http://localhost:8080/ui/index.html` (Shadow olarak bağlanın)

---

### 🎬 Senaryo 1 — Bilgi Gizleme (Information Hiding) ve Bilgi Asimetrisi [Süre: 5 Dakika]
Bu senaryo, ağ seviyesinde ve API katmanında bilgi gizlemenin (network-level information hiding) kusursuz çalıştığını ve Sauron'un pasif yeteneği ile dinamik algılama menzilinin nasıl güncellendiğini kanıtlar.

#### 1. Tur 0: Başlangıç Durumu Doğrulaması (Görsel ve Ağ Seviyesi)
1.  **Light Side (Sol Pencere):** "Connect to Game" butonuna basın. Frodo'nun (`ring-bearer`) haritada `the-shire` üzerinde yeşil bir halkayla göründüğünü gösterin.
2.  **Dark Side (Sağ Pencere):** "Connect to Game" butonuna basın. Haritada Frodo'nun kesinlikle **görünmediğini** vurgulayın.
3.  **Ağ Seviyesi Doğrulama (F12):** 
    *   Dark Side tarayıcısında `F12` geliştirici araçlarını açın. Ağ (Network) sekmesine gidin.
    *   Tarayıcıdan doğrudan şu API isteğini tetikleyin veya sekmeden gelen `WorldStateSnapshot` verisini gösterin:
        `GET http://localhost:8080/game/state?side=SHADOW`
    *   **Kanıt:** Dönen JSON yanıtında `"ring-bearer": {"currentRegion": ""}` şeklinde boş dize döndüğünü, Frodo'nun gerçek konumu olan `the-shire` bilgisinin ağ seviyesinde filtrelendiğini ve Dark Side istemcisine asla sızmadığını gösterin.

#### 2. Tur 1: Yol Ataması ve Witch-King'in Konumlandırılması
1.  **Light Side:**
    *   Birim: `ring-bearer` (Frodo Baggins)
    *   Emir Türü: `ASSIGN_ROUTE`
    *   Yol (Route 1): `the-shire` -> `bree` -> `weathertop` seçin ve **Submit Order** butonuna tıklayın.
2.  **Dark Side:**
    *   Birim: `witch-king` (The Witch-King of Angmar)
    *   Emir Türü: `DEPLOY_NAZGUL`
    *   Hedef Bölge: `bree` seçin ve **Submit Order** butonuna tıklayın.
3.  **Tur Sonu:** Her iki tarafta da **End Turn** butonuna basın. Tur başarıyla 1'e ilerler.
    *   *Gözlem:* Frodo `bree` bölgesine, Witch-King de `bree` bölgesine yerleşir. Ancak ilk 3 tur algılama engelli olduğu için (`hidden-until-turn = 3`), Witch-King aynı bölgede olmasına rağmen Frodo açığa çıkmaz.

#### 3. Tur 2 - Tur 3: Algılama Engelinin Geçilmesi
1.  **Light Side:** Sadece **End Turn**'e basın (Frodo atanmış rotasında ilerlemeye devam eder: `weathertop` yönünde).
2.  **Dark Side:** Sadece **End Turn**'e basın.
3.  Turları hızla geçerek Tur 4'e ulaşın. Bu esnada algılama mekanizmasının Tur 4 itibarıyla aktifleşeceğini açıklayın.

#### 4. Tur 4: Sauron Pasif Yeteneği ile +1 Menzil ve Tespit Edilme
1.  **Mevcut Durum:** Frodo `weathertop` bölgesindedir. Witch-King ise `bree` bölgesindedir. İki bölge arasındaki mesafe 1 birimdir.
2.  **Mekanizma:** Witch-King'in normal görüş menzili 2'dir. Ancak Sauron Mordor'da `ACTIVE` durumdadır. Sauron'un pasif yeteneği (Eye of Sauron) sayesinde tüm Nazgûl'lerin menzili +1 artarak Witch-King için **3** olur.
3.  **Sonuç:** Mesafe (1) <= Menzil (3) olduğu için Frodo tespit edilir (`exposed = true`).
4.  **Ekrandaki Gözlem:**
    *   **Dark Side (Sağ Pencere):** Event Log kısmına `RingBearerDetected` uyarısı düşer ve harita üzerinde `weathertop` bölgesinde Frodo'nun simgesi kırmızı bir ünlemle aniden **görünür** hale gelir.
    *   **Light Side (Sol Pencere):** Bu tespitten tamamen habersizdir, ekrana hiçbir uyarı düşmez. Bilgi asimetrisi ağ seviyesinde sürdürülmektedir.

---

### 🎬 Senaryo 2 — Büyü Yönlendirmesi (Maia Dispatch) ve Yol Mekanikleri [Süre: 5 Dakika]
Bu senaryo, tek bir `MAIA_ABILITY` emir yapısının konfigürasyona bağlı olarak Gandalf ve Saruman üzerinde nasıl farklı çalıştığını ve FellowshipGuard'ların Nazgûl engellemelerini nasıl sabote ettiğini gösterir.

#### 1. Adım: Gandalf ile Tıkalı Yolu Geçici Olarak Açma
1.  **Engelleme Kurulumu (Dark Side - Tur 5):**
    *   Birim: `nazgul-2`
    *   Emir Türü: `BLOCK_PATH`
    *   Hedef Yol: `moria-to-lothlorien` yolunu seçip **Submit Order** deyin. Turu sonlandırın.
    *   *Gözlem:* Haritada `moria-to-lothlorien` yolu **Kırmızı (Blocked)** renge dönüşür.
2.  **Yol Açma (Light Side - Tur 6):**
    *   Birim: `gandalf` (Moria veya Lothlórien sınırında)
    *   Emir Türü: `MAIA_ABILITY`
    *   Hedef Yol: `moria-to-lothlorien` yolunu seçip **Submit Order** deyin. Turu sonlandırın.
    *   *Gözlem:* Haritada yol **Mavi (Temporarily Open)** renge döner. Frodo ve dost birimler bu yoldan sorunsuzca geçebilirler.
3.  **Zaman Aşımı Doğrulaması:** Turları 2 kez boş bir şekilde ilerletin. 2 tur sonunda Gandalf'ın açtığı yolun otomatik olarak tekrar kırmızıya (**BLOCKED**) döndüğünü videoda gösterin.

#### 2. Adım: Saruman'ın Yolu Kalıcı Olarak Yozlaştırması
1.  **Dark Side:**
    *   Birim: `saruman` (Fords of Isen veya Edoras sınırında)
    *   Emir Türü: `MAIA_ABILITY`
    *   Hedef Yol: `fords-of-isen-to-edoras` yolunu seçip **Submit Order** deyin. Turu sonlandırın.
2.  **Sonuç:** Event log ekranında `PathCorrupted` uyarısı yayınlanır. Hedef yolun `surveillanceLevel` değeri kalıcı olarak **3** yapılır. Artık Gandalf veya başka bir birim bu yolu asla temizleyemez. Frodo bu yoldan geçerse otomatik olarak exposed olur.

#### 3. Adım: FellowshipGuard ile Yol Bloklamasını Önleme
1.  **Light Side:**
    *   Birim: `aragorn` (FellowshipGuard sınıfında bir lider)
    *   Konum: `bree` bölgesine getirin. Hedef yol `bree-to-weathertop` olacaktır. Turu bitirin.
2.  **Dark Side:**
    *   Birim: `witch-king` (Nazgûl)
    *   Emir Türü: `BLOCK_PATH`
    *   Hedef Yol: `bree-to-weathertop` yolunu seçin ve **Submit Order** deyin. Turu sonlandırın.
3.  **Sonuç:** `bree-to-weathertop` yolu **Kırmızıya DÖNMEZ, AÇIK (Open) kalmaya devam eder.**
4.  **Açıklama:** Terminal loglarında *"Nazgul block failed: FellowshipGuard is present..."* uyarısı basılır. Kurallar gereği, FellowshipGuard uç noktada beklediği sürece Nazgûl yolu kapatamaz.

---

### 🎬 Senaryo 3 — Hata Toleransı, Durum Kurtarma ve Exactly-Once [Süre: 5 Dakika]
Bu senaryo, cluster içerisindeki bir düğümün çökmesi durumunda sistemin kendini nasıl toparladığını ve en kritik olay olan `GameOver` durumunun çökmelere rağmen tam olarak bir kez (Exactly-Once) nasıl işlendiğini kanıtlar.

#### 1. Adım: Akka Shard Rebalance (Düğüm Çökmesi)
1.  Oyun normal bir şekilde oynanırken PowerShell terminalinden `akka-node-2` container'ını durdurun:
    ```powershell
    docker stop akka-node-2
    ```
2.  **Sistem Tepkisi (Gözlem):**
    *   Terminalden Akka Cluster loglarını (`docker logs akka-node-1 -f`) gösterin. Akka Cluster Sharding'in düğüm kaybını algıladığını (Split-Brain Resolver) ve `akka-node-2` üzerinde barınan Shard'ları (UnitActor, PathActor vb.) aktif olan `akka-node-1` ve `akka-node-3` üzerine taşıdığını (Rebalance) gösterin.
    *   Tarayıcıda oyuna devam edin ve sıradaki turların hiçbir kesinti, gecikme veya veri kaybı olmadan işlenmeye devam ettiğini eğitmen önünde kanıtlayın.
3.  **Düğümün Rejoin Olması:**
    ```powershell
    docker start akka-node-2
    ```
    Yazarak düğümü geri başlatın. Loglardan düğümün kümelenmeye tekrar katıldığını ve yük paylaşımına kaldığı yerden devam ettiğini gösterin.

#### 2. Adım: Kontrollü Aktarım (Controlled Failover) ve Exactly-Once Güvencesi (Sıfır Stres!)
1.  Frodo'yu `mount-doom` bölgesine ulaştırın.
2.  **Light Side:** Frodo birimiyle `DESTROY_RING` emrini verin ve **Submit Order** deyin (Henüz **End Turn** butonlarına basmayın).
3.  **Ana Düğümü Çökertme (Zamanlama Kaygısı Yok!):**
    *   Turu sonlandırmadan önce, sistemin beyni (`WorldStateActor` singleton'ı) ve API geçidini barındıran `akka-node-1` container'ını durdurun:
        ```powershell
        docker stop akka-node-1
        ```
4.  **Yedek Düğüme Geçiş (Failover & Port Fallback):**
    *   `http://localhost:8080` adresi artık kapalı olacaktır. Tarayıcıda adres çubuğunu yedek Akka düğümü olan `http://localhost:8083` (`akka-node-3` portu) olarak güncelleyin ve her iki tarafı da bağlayın.
    *   **Gözlem:** Tüm oyun durumunun ve Frodo'ya az önce verdiğiniz `DESTROY_RING` emrinin **hiçbir veri kaybı olmadan korunduğunu** eğitmenlere gösterin (Akka Persistence ve Kafka durum kurtarma sayesinde!).
5.  **Oyunu Sonlandırma:**
    *   Yedek düğüm arayüzü (port 8083) üzerinden hem Light Side hem de Dark Side için **End Turn** butonuna basın.
    *   `WorldStateActor` otomatik olarak arka planda `akka-node-3` üzerinde rebalance edilerek ayağa kalkmış ve tur sonunu başarıyla işlemiştir! Arayüzde oyunun sonlandığını (`FREE_PEOPLES` kazandı) gösterin.
6.  **Exactly-Once (Tam Olarak Bir Kez) Kanıtı:**
    *   Terminalden Kafka broadcast konusunu baştan itibaren dinleyin:
        ```powershell
        docker compose exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic game.broadcast --from-beginning
        ```
    *   **Mükemmel Kanıt:** En kritik ana düğümün çökmesine ve singleton aktörün başka bir makineye taşınmasına (failover) rağmen, çıktıda `GameOver` eventinin **tam olarak bir kez (exactly-once)** basıldığını gösterin. Akka ve Kafka transaction entegrasyonu sayesinde en ufak mükerrerlik veya veri kaybı yaşanmamıştır!

#### 🛠️ Alternatif Yöntem: %100 Otomatik Python Scripti ile Canlı Şov! (Tavsiye Edilir 🌟)
Eğer çökme zamanlamasını ve Kafka doğrulamalarını manuel yapmakla uğraşmak istemiyorsanız, arka planda milisaniyelik hassasiyetle çalışan **otomatik Python scriptimizi** eğitmenlerin önünde çalıştırabilirsiniz:
1.  Terminalinizde şu komutu çalıştırarak testi başlatın:
    ```powershell
    python scratch/test_exactly_once_crash.py
    ```
2.  **Scriptin Otomatik Yaptığı Harika İşler:**
    *   Oyunu tamamen temiz bir başlangıç durumuna getirir.
    *   Frodo'ya 7 adımlık rotasını atar ve 7 tur boyunca her iki taraf için otomatik `END_TURN` fırlatarak Frodo'yu `mount-doom` bölgesine ulaştırır.
    *   Hüküm Dağı'na ulaşınca `DESTROY_RING` ve `END_TURN` emirlerini verir.
    *   **Milisaniyelik Hassasiyetle Çökertme:** Tur işlenirken, tam olarak aynı anda `docker kill akka-node-1` komutunu çalıştırarak ana sunucuyu çökertir!
    *   Yedek düğüme (`akka-node-3` - Port 8083) bağlanarak durumun ve oyun sonunun başarıyla işlendiğini doğrular.
    *   Ana düğümü geri başlatır ve Kafka `game.broadcast` konusunu tarayarak `GameOver` olayının **tam olarak bir kez (Exactly-Once)** basıldığını ekrana yeşil onay işaretiyle yazar:
        `✅ SUCCESS: Exactly-Once guarantee verified! GameOver was written exactly once.`

---

## 🙋‍♂️ Q&A SORULARI VE KOD BAZLI KESİN CEVAPLARI

Proje tesliminde eğitmenler tarafından sorulacak 8 adet sorunun Scala kodundaki tam dosya yolları ve mantıksal açıklamaları aşağıdadır:

---

### ❓ Soru 1: Nazgûl'lerin algılama menzilinin (detection range) kodda uygulandığı yeri gösterin. Bu mantıkta kesinlikle `"witch-king"` gibi bir dize (string literal) bulunmamalıdır.
#### 🎯 Kesin Cevap:
*   Menzil kontrolü, **[WorldStateActor.scala](file:///c:/Users/osman/OneDrive/Masaüstü/dis/option-a/src/main/scala/rotr/actors/WorldStateActor.scala#L80-L84)** dosyası içerisinde her turun işlendiği `Step 12` (Detection Check) aşamasında yapılır.
*   **Kod Segmenti:**
    ```scala
    val nazguls = shadowStates.filter(s => s._1.unitClass == "Nazgul" || s._1.unitClass == "WitchKing")
    val detectedBy = nazguls.find { case (uConf, uState) =>
      rotr.models.GameMap.distance(uState.region, rbState.trueRegion) <= (uConf.detectionRange + rangeBonus)
    }
    if (detectedBy.isDefined) isExposed = true
    ```
*   **Gerekçe:** Görüldüğü üzere kodda hiçbir `"witch-king"` veya `"nazgul-2"` gibi birim ID stringi bulunmamaktadır. Kontrol tamamen sınıfsal bazda (`unitClass == "Nazgul"`) ve konfigürasyondan yüklenen dinamik `detectionRange` alanı üzerinden yapılmaktadır.

---

### ❓ Soru 2: Gandalf ve Saruman'ın ikisi de `MaiaAbility` emrini alıyor. Bu yönlendirmenin (dispatch) tam olarak nerede yapıldığını ve hangi konfigürasyon alanının sonucu belirlediğini gösterin.
#### 🎯 Kesin Cevap:
*   Yönlendirme işlemi **[OrderConsumer.scala](file:///c:/Users/osman/OneDrive/Masaüstü/dis/option-a/src/main/scala/rotr/kafka/OrderConsumer.scala#L509-L549)** dosyası içinde tek bir `MAIA_ABILITY` case yapısında gerçekleşir.
*   **Belirleyici Konfigürasyon Alanı:** Birimin **`side`** (FreePeoples veya Shadow) alanıdır.
*   **Kod Segmenti:**
    ```scala
    } else if (orderType == "MAIA_ABILITY") {
          val pathId = payload.replace("\"", "")
          if (unitConf.maia) {
              unitConf.side match {
                  case rotr.models.FreePeoples => // Gandalf: Yolu geçici açar
                      val reply = Await.result(sharding.entityRefFor(PathActor.TypeKey, pathId).ask(ref => PathActor.MaiaAbility(rotr.models.FreePeoples, ref)), 3.seconds)
                      // Gandalf Cooldown (3 Tur) ayarlanır
                  case rotr.models.Shadow =>      // Saruman: Yolu kalıcı yozlaştırır
                      if (unitConf.maiaAbilityPaths.contains(pathId)) {
                          val reply = Await.result(sharding.entityRefFor(PathActor.TypeKey, pathId).ask(ref => PathActor.MaiaAbility(rotr.models.Shadow, ref)), 3.seconds)
                          // Saruman Cooldown (2 Tur) ayarlanır
                      }
              }
          }
    }
    ```

---

### ❓ Soru 3: Lothlórien'de bir FellowshipGuard bulunuyor. Bir Nazgûl `lothlorien-to-emyn-muil` yolunu kalıcı olarak kapatmaya (BlockPath) çalışıyor. Adım adım tam olarak ne yaşandığını açıklayın.
#### 🎯 Kesin Cevap:
1.  İstemci (Karanlık Taraf), `BLOCK_PATH` emrini `lothlorien-to-emyn-muil` yolu için gönderir.
2.  Emir Kafka `game.orders.raw` üzerinden işlenerek doğrulanır ve `game.orders.validated` konusuna yazılır.
3.  **[OrderConsumer.scala](file:///c:/Users/osman/OneDrive/Masaüstü/dis/option-a/src/main/scala/rotr/kafka/OrderConsumer.scala#L550-L566)** içerisinde bu emir işlenirken, gerçek zamanlı `unitStates` listesinden yolun uç noktalarında (`lothlorien` veya `emyn-muil`) aktif bir `FellowshipGuard` olup olmadığı taranır:
    ```scala
    val guardPresent = unitStates.exists { u =>
        allUnits(u.id).unitClass == "FellowshipGuard" && u.status == "ACTIVE" && pathEndpoints.contains(u.region)
    }
    ```
4.  Lothlórien'de guard olduğu için `guardPresent` değeri `true` döner.
5.  Aşağıdaki kontrol bloğu devreye girer:
    ```scala
    if (isNazgul && guardPresent) {
        system.log.info(s"Nazgul block failed: FellowshipGuard is present...")
    }
    ```
    Bu nedenle ilgili `PathActor`'e bloklama mesajı **gönderilmez**. Yol açık kalmaya devam eder, bloklama başarısız olur.

---

### ❓ Soru 4: Yüzük Taşıyıcısının (Ring Bearer) konumunun, Karanlık Taraf (Dark Side) istemcisine ulaşmadan önce yanıttan çıkarıldığı yeri kodda gösterin.
#### 🎯 Kesin Cevap:
*   Güvenlik asimetrisi hem REST API'de hem de canlı SSE (Server-Sent Events) akışında uygulanır:
1.  **REST API (GET /game/state):** **[ApiRouter.scala](file:///c:/Users/osman/OneDrive/Masaüstü/dis/option-a/src/main/scala/rotr/http/ApiRouter.scala#L70-L72)** içinde, durum sorgulanırken `side == "SHADOW"` ise ve Frodo açığa çıkmamışsa (`!exposed`) konum sıfırlanır:
    ```scala
    val region = if (side == "SHADOW" && !rbState.exposed) "" else rbState.trueRegion
    ```
2.  **SSE Canlı Akışı:** **[ApiRouter.scala](file:///c:/Users/osman/OneDrive/Masaüstü/dis/option-a/src/main/scala/rotr/http/ApiRouter.scala#L327-L334)** içinde, yayılan `WorldStateSnapshot` olayı istemciye gönderilmeden önce maskelenir:
    ```scala
    val region = if (side == "SHADOW" && !exposedVal) "" else trueRegionVal
    ```

---

### ❓ Soru 5: Sauron asla emir almaz. Eye of Sauron pasif etkisi nasıl uygulanır ve kodda nerededir?
#### 🎯 Kesin Cevap:
*   Sauron'un pasif etkisi, **[WorldStateActor.scala](file:///c:/Users/osman/OneDrive/Masaüstü/dis/option-a/src/main/scala/rotr/actors/WorldStateActor.scala#L75-L78)** içinde, her tur sonu algılama adımında (`Step 12`) otomatik olarak hesaplanır.
*   **Kod Segmenti:**
    ```scala
    val sauronActiveInMordor = shadowStates.exists { case (uConf, uState) =>
      uConf.unitClass == "Maia" && uConf.side == rotr.models.Shadow && uConf.indestructible && uState.status == "ACTIVE" && uState.region == "mordor"
    }
    val rangeBonus = if (sauronActiveInMordor) 1 else 0
    ```
*   Sauron bir `Maia`'dır, Shadow tarafındadır, `indestructible` (yok edilemez) özelliğe sahiptir (config'den) ve konumu `"mordor"` ile durumu `"ACTIVE"` ise `rangeBonus` **1** yapılır ve tüm Nazgûl'lerin algılama menziline eklenir.

---

### ❓ Soru 6: (Option A) Bir Akka düğümü (node) WorldStateActor tur işlemesi sırasında çöküyor. Çöküşten yeniden başlamaya kadar eyalet kurtarma (state recovery) sürecini anlatın.
#### 🎯 Kesin Cevap:
1.  **Düğüm Çöküşü Algılama:** Cluster içindeki düğümler birbirini heartbeat'ler ile izler. Bir düğüm çöktüğünde `Split-Brain Resolver` bunu algılar ve kümeden çıkarır.
2.  **Singleton Taşınması:** `WorldStateActor` bir Cluster Singleton olduğu için, çöken düğüm üzerindeyse, Akka Cluster Singleton Manager en eski aktif düğümde bu aktörü yeniden ayağa kaldırır.
3.  **Durum Geri Yükleme (State Recovery):** Aktör yeniden başlarken `EventSourcedBehavior` altyapısı sayesinde kendi `persistenceId`'sini kullanarak LevelDB üzerindeki en son kaydedilen Snapshot'ı yükler.
4.  **Journal Replay:** Snapshot tarihinden sonra LevelDB Journal dosyasına yazılmış olan tüm `Event` kayıtları (örn: `TurnCompleted`) sırayla ve hızlıca tekrar işletilir (replay). Aktör çöküş anındaki tam durumuna milisaniyeler içinde geri ulaşır ve yeni gelen mesajları kabul etmeye başlar.

---

### ❓ Soru 7: (Option B) A Go instance crashes mid-turn. Walk through how state is recovered from Kafka on restart.
#### 🎯 Kesin Cevap:
1.  Option B mimarisinde Go instance'ları tamamen **stateless** (durumsuz) tasarlanmıştır. Tüm kalıcı durum Kafka'nın log-compacted (günlük sıkıştırmalı) `game.session` ve `game.events.*` konularında barındırılır.
2.  Bir Go instance'ı çöktüğünde Kafka tüketici grubu (Consumer Group) rebalance tetikler ve çöken düğümün bölmelerini (partitions) diğer Go düğümlerine atar.
3.  Çöken Go düğümü yeniden başladığında, Kafka grubuna tekrar katılır. `game.session` konusunu **en baştan (earliest)** okumaya başlar.
4.  Log-compaction sayesinde en son durum kayıtlarını okuyarak local `KTable` bellek haritalarını (UnitKTable, PathKTable, vb.) sıfırdan ve anında inşa eder. Böylece oyun durumu kusursuz şekilde geri kazanılır.

---

### ❓ Soru 8: game.session günlük sıkıştırma (log compaction) kullanıyor. game.broadcast ise 1 saatlik saklama (retention) ile silme (delete) kullanıyor. Servisiniz oyuna başladıktan 30 dakika sonra yeniden başlarsa, mevcut tur numarasını ve dünya durumunu nasıl kurtarır?
#### 🎯 Kesin Cevap:
1.  **Mevcut Tur ve Dünya Durumu Kurtarma (`game.session`):**
    *   Bu konu `compact` (sıkıştırma) temizlik politikasına sahiptir. Kafka, her bir session anahtarı için sadece **en son yazılan güncel durum mesajını** saklar.
    *   Servis 30. dakikada çöktükten sonra yeniden başladığında, `game.session` konusunu en baştan okur. Sıkıştırılmış ofsetler nedeniyle sadece en son tur numarasını ve dünya durumunu içeren tek bir `WorldStateSnapshot` kaydını çeker ve mevcut tur ile dünya durumunu anında kurtarır.
2.  **SSE Canlı Olay Akışı Geri Kazanımı (`game.broadcast`):**
    *   Bu konu 1 saatlik `retention` süresine sahiptir. Dolayısıyla son 30 dakika içindeki tüm hareket ve combat olayları bu konuda hala durmaktadır.
    *   Servis yeniden başladığında, son 30 dakikadaki olayları konunun başından okuyarak çeker ve harita üzerindeki olay geçmişini (SSE stream) tarayıcıya yeniden besler. Kullanıcı tarayıcıyı yenilese bile son 30 dakikanın tüm log geçmişini eksiksiz görür.

---

## 📋 PROJE DEĞERLENDİRME VE KONTROL KRİTERLERİ

Proje kontrollerinde sizden istenen ve sunumda mutlaka göstermeniz gereken 5 temel başlığın açıklaması ve gösterim planı:

### 1. Servislerin Dağıtık Çalıştırılmasının Anlatımı ve Gösterimi
*   **Mimarinin Dağıtık Yapısı:** Sistemimiz Docker Compose üzerinde sanal olarak 3 ayrı Akka Cluster düğümü (`akka-node-1`, `akka-node-2`, `akka-node-3`) olarak çalışmaktadır.
*   **Nasıl Gösterilecek?**
    *   Terminalde `docker compose ps` komutunu çalıştırarak seed node (`akka-node-1` - Port 2551) ile diğer düğümlerin (Port 2552, Port 2553) ayrı container'lar olarak ayakta olduğunu gösterin.
    *   Akka Cluster'ın dağıtık sharding yapısını loglardan gösterin. API router'ın gelen istekleri Kafka aracılığıyla bu 3 düğüme nasıl dinamik olarak dağıttığını anlatın.

### 2. Proje Kodunun Çalıştırılması ve Karşılıklı Senaryonun İşletimi
*   **Nasıl Gösterilecek?**
    *   Tarayıcıları açıp `http://localhost:8080/ui/index.html` adresine gidin.
    *   Sol tarafta Light Side, sağ tarafta Dark Side yan yana konumlandırılır.
    *   **Karşılıklı Senaryo Akışı:**
        *   Frodo'ya rotasını atayın (`AssignRoute`).
        *   Witch-King ile pusu kurun (`DeployNazgul`).
        *   Turları ilerletin ve her turda iki tarafın hareketlerinin Kafka event backbone (`game.events.*` konuları) üzerinden tarayıcılara SSE ile anlık olarak yansıtıldığını gösterin.

### 3. Kodun Önemli Bölümlerinin Açıklanması
Değerlendirmede kodun kalbi olan şu bileşenleri gösterin:
*   **[WorldStateActor.scala](file:///c:/Users/osman/OneDrive/Masaüstü/dis/option-a/src/main/scala/rotr/actors/WorldStateActor.scala):** 13 adımlık tur işleme mekanizmasının (`Step 1` ile `Step 13` arası) sırayla nasıl işletildiğini gösterin.
*   **[OrderConsumer.scala](file:///c:/Users/osman/OneDrive/Masaüstü/dis/option-a/src/main/scala/rotr/kafka/OrderConsumer.scala):** Gelen oyuncu emirlerinin Kafka'dan çekilip Actor sharding region'larına nasıl aktarıldığını ve bloklama engellerinin nasıl sorgulandığını gösterin.
*   **[ApiRouter.scala](file:///c:/Users/osman/OneDrive/Masaüstü/dis/option-a/src/main/scala/rotr/http/ApiRouter.scala):** Ring Bearer konumunun Dark Side'dan nasıl maskelenerek gizlendiğini (Information Hiding) gösterin.

### 4. Test Senaryolarının İşletimi
*   **Birim Testleri (Unit Tests):** 
    *   Terminalde `make test` veya `sbt test` çalıştırarak projedeki tüm testlerin (`UnitActorSpec`, `PathActorSpec`, `CombatSpec`, `RingBearerActorSpec`) başarıyla geçtiğini gösterin.
    *   **Entegrasyon Testleri (Integration Tests):** 
    *   Workspace dizinindeki entegrasyon test scriptlerini (`python scratch/test_game_over.py` ve `python scratch/simulate_scenarios.py`) çalıştırarak oyunun baştan sona otomatik simülasyonunu ve senaryoların doğruluğunu kanıtlayın.

### 5. Raporun (Mimari Belgesinin) Açıklanması
*   Proje kök dizininde bulunan **[architecture_document.md](file:///c:/Users/osman/OneDrive/Masaüstü/dis/architecture_document.md)** belgesini açın.
*   Mermaid şemaları ile çizilmiş olan **Sistem Mimarisi**, **Aktör Hiyerarşisi**, **Durum Makineleri** ve **Kafka Topolojilerini** eğitmenlere kısaca özetleyin. 
*   Akka modelinin concurrent ve turn-based yapıda sağladığı lock-free durum yönetimini (Paradigm Justification) vurgulayın.

---

## 🎤 RAPORLARIN VE DİYAGRAMLARIN VİDEO SUNUM ANLATIM METNİ (TÜRKÇE)

*Eğer sunum videosunda veya canlı jüride mimari raporu (architecture_document.md) açıp şemaları açıklamanız istenirse, aşağıdaki akıcı ve teknik olarak son derece yetkin Türkçe metni doğrudan seslendirerek anlatabilirsiniz. Bu metin, şemaları eğitmenlere en profesyonel şekilde aktaracaktır.*

---

### 🎙️ Giriş ve Genel Mimari Yaklaşım (System Diagram & Data Flow)

> **"Değerli hocalarım, şimdi sizlere projemizin bel kemiğini oluşturan dağıtık mimariyi ve veri akış şemamızı açıklamak istiyorum. (Rapordaki '1.1 Architectural Blueprint' şemasını ekranda gösterin.)**
>
> Projemizde **Option A (Akka Typed Cluster Sharding + Kafka)** paradigmasını seçtik. Bu mimarinin en büyük avantajı, tamamen **olay güdümlü (event-driven)** olması ve **durumsuz (stateless) sunum katmanı** ile **durumlu (stateful) oyun motorunu** birbirinden kusursuz şekilde ayırmasıdır.
>
> **Veri akışımız şu şekilde işliyor:**
> 1. Kullanıcı arayüzünden gelen tüm ham oyuncu hareketleri ve büyü istekleri, REST API katmanımıza (`ApiRouter`) HTTP POST olarak düşer. API katmanımız durumsuzdur ve gelen istekleri Avro şemasıyla doğrulayıp doğrudan `game.orders.raw` Kafka konusuna yazar. İstemciye anında `202 Accepted` yanıtı dönülerek arka planda işleme başlanır.
> 2. `OrderConsumer` adını verdiğimiz Akka Stream yapımız, bu ham emirleri tüketir. Kafka üzerinde çalışan KTable yapılarından (yollar, birimler ve turn bilgisi) güncel verileri çekerek **8 kritik oyun kuralını** doğrular. Hatalı emirleri doğrudan `game.dlq` (Dead Letter Queue) konusuna fırlatırken, geçerli emirleri `game.orders.validated` konusuna yazar.
> 3. Buradan sonra cluster sharding yapımız devreye girer. Emirler, küme içerisindeki sharded aktörlere (`UnitActor`, `PathActor`, `RegionActor`) veya cluster singleton olarak çalışan merkezi yöneticilere (`WorldStateActor`, `RingBearerActor`) typed mesajlar olarak dağıtılır.
>
> Bu sayede ağ yükünü ve hesaplama maliyetini 3 ayrı Akka düğümüne dinamik olarak dağıtmış oluyoruz."

---

### 🎙️ Aktör Hiyerarşisi ve Hata Toleransı (Actor Hierarchy & Supervision)

> **"Şimdi sistemimizin iç yapısını ve hata toleransı (fault-tolerance) mekanizmalarımızı göstermek istiyorum. (Rapordaki '2.1 Actor Hierarchy' şemasını açın.)**
>
> Akka Typed hiyerarşimizde her aktörün yaşam döngüsü ve olası sistem çökmelerindeki kurtarma stratejisi en ince ayrıntısına kadar planlanmıştır:
> *   **UnitSupervisor (Birim Denetleyici):** En kritik durumları barındıran `UnitActor` shard'larımızı yönetir. Birim aktörlerinde sistem kaynaklı bir çökme (örneğin LevelDB yazım hatası) yaşanırsa, denetleyicimiz **Exponential Backoff (Üstel Geri Çekilme)** stratejisini uygular. Hatalar ardı ardına devam ederse 200 milisaniyeden başlayıp 30 saniyeye kadar bekleme süreleri koyarak sistemi boğmaktan kaçınır. 60 saniyede 5'ten fazla çökme olursa hata sistem geneline eskalasyonla iletilir.
> *   **Path ve Region Denetleyicilerimiz:** Kullanıcılardan gelebilecek geçersiz geçiş isteklerinde veya sıra dışı durumlarda aktörün tamamen kapanıp durumunu kaybetmemesi için **'Resume' (Devam Et)** stratejisiyle yapılandırılmıştır. Yani iş mantığı hatalarında aktör sıfırlanmaz, hata loglanır ve aktör çalışmaya devam eder.
> *   **Durum Geri Yükleme (LevelDB):** Her aktör birer `EventSourcedBehavior` nesnesidir. Aktörler üzerindeki durum değişimleri LevelDB Journal'a yazılır ve her 10 olayda bir snapshot (durum resmi) alınır. Bir düğüm çöktüğünde aktör yeni düğümde ayağa kalkarken önce en son snapshot'ı yükler, ardından kalan journal loglarını yeniden işleterek (replay) milisaniyeler içinde çöküş anındaki tam durumuna geri döner."

---

### 🎙️ Durum Makineleri (State Machines)

> **"Birimlerimizin ve harita yollarımızın durum geçişleri tamamen dinamik durum makineleri tarafından kontrol edilmektedir. (Rapordaki '2.2 UnitActor' ve '2.3 PathActor' şemalarını gösterin.)**
>
> *   **UnitActor Durum Makinesi:** Birimlerimiz başlangıçta `ACTIVE` durumdadır. Hareket emirlerinde geçici olarak `Moving` durumuna geçerler ve adım tamamlandığında `ACTIVE` durumuna geri dönerler. Eğer savaşta güçleri 0'ın altına düşerse, birimin konfigürasyon özelliklerine bakarız. Eğer birim Witch-King gibi `indestructible` ise gücü en az 1'de sabitlenir ve `ACTIVE` kalır. Nazgûl'ler gibi `respawns` özelliği varsa `RESPAWNING` durumuna geçerek 3 tur boyunca beklerler. Diğer normal birimler ise doğrudan `DESTROYED` durumuna geçer.
> *   **PathActor Durum Makinesi:** Yollarımız varsayılan olarak `OPEN` durumundadır. Yol kapatıldığında `BLOCKED` durumuna geçerler. Gandalf yetenek kullandığında yol `TEMPORARILY_OPEN` durumuna geçer ve 2 turluk dahili sayacını başlatır. Süre dolduğunda üzerinde halen düşman bir blokçu varsa tekrar otomatik olarak `BLOCKED` durumuna döner, yoksa `OPEN` durumuna geri çekilir. Saruman'ın kalıcı yozlaştırma yeteneğinde ise yol doğrudan `PathCorrupted` eventini yayar ve yozlaşma kalıcı hale gelir."

---

### 🎙️ Kafka Yapısı ve Bilgi Asimetrisi (Kafka Topics & Information Asymmetry)

> **"Son olarak Kafka konularımızı ve bilgi gizliliğini nasıl sağladığımızı açıklayayım. (Rapordaki '3.1 Topic' şemasını ve tablosunu gösterin.)**
>
> Sistemimizde **10 adet benzersiz Kafka konusu** aktif olarak kullanılmaktadır. Bunlar arasında bilgi asimetrisini korumak adına çok hassas bir veri yönlendirme mekanizması kurduk:
> *   Yüzük Taşıyıcısının (Frodo) gerçek konumu asla genel `game.broadcast` veya `game.session` konularında yayınlanmaz. Sadece cluster içindeki `RingBearerActor` singleton'ında saklanır.
> *   Frodo'nun konum güncellemeleri yalnızca Light Side oyuncusuna özel `game.ring.position` konusuna yazılırken; yakalanma ve tespit edilme olayları Dark Side oyuncusuna özel `game.ring.detection` konusuna gider.
> *   `ApiRouter` katmanımız, Dark Side tarayıcısına SSE akışı yaparken genel durum şeması olan `WorldStateSnapshot` içerisindeki `ringBearer.currentRegion` değerini ağ seviyesinde boş dize (`""`) olarak maskeler. Böylece Dark Side oyuncusu, Frodo yakalanmadığı veya tespit edilmediği sürece onun yerini ağ trafiğini dinlese bile asla öğrenemez.
> *   Ayrıca, sistem çökmelerinde en son oyun durumunu kurtarmak amacıyla `game.session` üzerinde **Log Compaction (Günlük Sıkıştırma)** politikası kullanılarak sadece en güncel oturum bilgisinin saklanması garanti edilmiştir."

