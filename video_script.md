# 🎙️ Yüzüklerin Efendisi (Ring of the Middle Earth) Video Sunum Seslendirme Metni (Script)

Bu konuşma metni, projenizin 15 dakikalık video sunumunu veya canlı demosunu kaydederken **kelimesi kelimesine okuyabileceğiniz ya da sunumda takip edebileceğiniz** profesyonel ve teknik olarak üst düzey bir seslendirme rehberidir.

---

## 🎬 SENARYO 1: Bilgi Gizleme (Information Hiding) & Bilgi Asimetrisi
* **Süre:** ~4-5 Dakika
* **Ekran Düzeni:** Sol pencerede Free Peoples (`file:///.../ui/index.html`), sağ pencerede Shadow (`file:///.../ui/index.html`) yan yana açık.

---

### 🎙️ Konuşma Metni

> **[GİRİŞ VE HOŞ GELDİNİZ]**
> *"Değerli hocalarım, Yüzüklerin Efendisi: Orta Dünya Savaşı projemizin canlı sunumuna hoş geldiniz. Sunumumuzda, geliştirdiğimiz dağıtık oyun motorunun en kritik üç özelliğini canlı olarak göstereceğiz. İlk senaryomuz: **Bilgi Gizleme (Information Hiding) ve Bilgi Asimetrisi**."*

> **[BAŞLANGIÇ DURUMU DOĞRULAMASI]**
> *"Şu anda oyunumuz Tur 0'da yani başlangıç durumunda. Sol tarafta Özgür Halklar (Free Peoples), sağ tarafta ise Gölge Güçleri (Shadow) arayüzünü görüyorsunuz. Her iki pencerede de **'Connect to Game'** butonuna tıklıyorum.*
>
> *(Sol pencereyi göstererek)* *Özgür Halklar tarafında Yüzük Taşıyıcısı Frodo'nun haritada `the-shire` bölgesinde başladığını net bir şekilde görebiliyoruz.*
>
> *(Sağ pencereyi göstererek)* *Ancak Gölge Güçleri tarafına baktığımızda, Frodo'nun konumu tamamen gizlenmiştir ve haritada hiçbir simge görünmemektedir. Bu, oyun kurallarının gerektirdiği en temel gizlilik kuralıdır.*
>
> *Şimdi bu durumun sadece görsel bir hile olmadığını, ağ seviyesinde de korunduğunu kanıtlayalım. API endpoint'imize bir `GET` isteği atıyorum: `http://localhost:8080/game/state?side=SHADOW`.*
>
> *Dönen JSON yanıtına baktığımızda, `ring-bearer.currentRegion` bilgisinin boş dize (`""`) olarak geldiğini görüyoruz. Yani Frodo'nun gerçek konumu olan `the-shire` bilgisi, API katmanımızda filtreleme kuralları ile maskelenerek Gölge tarafına ağ trafiği dinlense dahi asla sızdırılmamaktadır."*

> **[TUR 1 - TUR 3 GEÇİŞİ]**
> *"Şimdi ilk hamlelerimizi yapalım.*
> 
> *Sol tarafta Frodo'yu seçiyorum. Emir olarak **'ASSIGN_ROUTE'** seçip `the-shire -> bree -> weathertop` rotasını atıyorum ve **Submit Order** diyorum.*
>
> *Sağ tarafta ise Witch-King birimini seçiyorum. Emir olarak **'DEPLOY_NAZGUL'** seçip hedef bölgeyi `bree` olarak belirliyorum ve **Submit Order** diyorum.*
>
> *Şimdi her iki tarafta da sırayla **End Turn** butonlarına basarak Tur 1'i sonlandırıyorum. Oyun motorumuz siparişleri Kafka üzerinden işledi ve turu 1'e ilerletti. Frodo ve Witch-King şu an `bree` bölgesinde yan yana gelmiş durumdalar.*
>
> *Ancak kurallarımız gereği ilk 3 tur boyunca algılama mekanizması engellidir (`hidden-until-turn = 3`). Bu yüzden turları hızlıca geçmek için Tur 2 ve Tur 3'te doğrudan **End Turn** butonlarına basarak Tur 4'e ulaşıyorum."*

> **[TUR 4 DETECTED ŞOVU]**
> *"Şu an Tur 4'e ulaştık ve algılama mekanizması devreye girdi. Frodo şu an rotasındaki `weathertop` bölgesinde, Witch-King ise `bree` bölgesindedir. İki bölge arasındaki mesafe 1 birimdir.*
>
> *Witch-King'in normal algılama menzili 2 birimdir. Ancak Sauron şu anda Mordor'da aktif durumda olduğu için tüm Nazgûl birimlerine pasif olarak +1 menzil bonusu kazandırıyor ve Witch-King'in menzili **3** birime çıkıyor.*
>
> *Mesafe 1 <= 3 olduğu için Frodo tespit edildi!*
>
> *Ekranda gördüğünüz gibi, sağ taraftaki Gölge Güçleri'nin Event Log ekranına `RingBearerDetected` uyarısı düştü ve haritada `weathertop` bölgesinde Frodo'nun simgesi aniden görünür hale geldi.*
>
> *Sol taraftaki Özgür Halklar ise bu tespitten tamamen habersizdir. API katmanımız, bilgi asimetrisini korumak amacıyla bu tespit olayını yalnızca Gölge tarafına özel SSE kanalından (`game.ring.detection`) beslemiştir."*

---

## 🎬 SENARYO 2: Maia Yetenekleri & Yol Mekanikleri
* **Süre:** ~4-5 Dakika
* **Ekran Düzeni:** Aynı yan yana pencereler üzerinden devam ediliyor.

---

### 🎙️ Konuşma Metni

> **[GANDALF YOL AÇMA VE TIMING RECOVERY]**
> *"Canlı gösterimizin ikinci senaryosunda, tek bir `MAIA_ABILITY` emir yapısının konfigürasyona bağlı olarak Gandalf ve Saruman üzerinde nasıl farklı davrandığını ve dinamik yol engelleme mekanizmalarını göstereceğiz.*
>Öncelikle gandalfı assign route ile RIVENDELL'den Osgilath'a götürüyoruz test için.
> *Sonrasında sağ taraftaki Gölge oyuncusuyla `nazgul-2` birimini seçiyorum. Emir olarak **'BLOCK_PATH'** seçip `Minas morgul - osgilath` yolunu hedefliyorum ve **Submit Order** deyip turu sonlandırıyorum.*
>
> *Gördüğünüz gibi, harita üzerinde `Minas morgul - osgilath` yolu kırmızı kesikli bir çizgiye dönüşerek tamamen **BLOCKED (Bloklu)** durumuna geçti.*
>
> *Şimdi sol tarafta `gandalf` birimimizi seçiyorum. Emir olarak **'MAIA_ABILITY'** seçip bu tıkalı `Minas morgul - osgilath` yolunu hedefliyorum. **Submit Order** deyip turu sonlandırıyorum.*
>
> *Haritada yolun rengi anında **maviye (TEMPORARILY_OPEN)** döndü. Artık Frodo bu yolu güvenle kullanabilir. Gandalf'ın açtığı bu yol kurallara göre tam olarak 2 tur boyunca açık kalacaktır.*
>
> *Göstermek adına turları 2 kez boş olarak sonlandırıyorum. 2 turun sonunda yolun otomatik olarak tekrar eski bloklu durumuna, yani kırmızı kesikli çizgiye döndüğünü haritada canlı olarak görüyoruz."*

> **[SARUMAN YOZLAŞTIRMA]**
> *"Şimdi Saruman'ın yozlaştırma yeteneğini görelim. Sağ pencerede `saruman` birimini seçiyorum. **'MAIA_ABILITY'** emriyle `fords-of-isen-to-isengrad` yolunu hedefleyip **Submit Order** diyorum ve turu sonlandırıyorum.*
>
> *Event Log ekranına `PathCorrupted` uyarısı düşüyor ve bu yol kalıcı olarak yozlaşıyor. Artık Gandalf dahil hiçbir güç bu yolu tekrar temizleyemez. Frodo bu yoldan geçerse otomatik olarak açığa çıkacaktır."*

> **[FELLOWSHIP GUARD BLOK ENGELLEME]**
> 
> *"Son olarak, dost kahramanlarımızın Nazgûl bloklarını nasıl engellediğini gösterelim.*
>Witch kingi DEPLOY NAZGUL emri ile "bree"ye gönderiyorum
> *Sol tarafta `aragorn` birimimizi `bree` bölgesine getirip turu bitiriyorum. Aragorn bir `FellowshipGuard` sınıfı birimdir.*
>
> *Sağ tarafta Witch-King ile Aragorn'un hemen yanındaki `bree-to-weathertop` yolunu kapatmak için **'BLOCK_PATH'** emri verip turu sonlandırıyorum.*
>
> *Gördüğünüz gibi, yol **kırmızıya dönmedi, gri (OPEN) kalmaya devam etti**! Sunucu loglarımıza baktığımızda `--- BLOK ENGELLENDİ ---` uyarısı basıldı. Kurallarımız gereği, FellowshipGuard uç noktalardan birinde beklediği sürece Nazgûl yolları kapatamaz."*

---

## 🎬 SENARYO 3: Kontrollü Aktarım (Controlled Failover) & Exactly-Once Güvencesi
* **Süre:** ~4-5 Dakika
* **Ekran Düzeni:** Sol ve sağ pencereler açık, altta PowerShell/Terminal penceresi görünüyor.

---

### 🎙️ Konuşma Metni

> **[GİRİŞ VE SHARD REBALANCE]**
> *"Canlı gösterimizin en kritik ve teknik olarak en iddialı kısmına geldik: **Hata Toleransı, Kontrollü Aktarım (Failover) ve Exactly-Once İşlem Güvencesi**.*
>
> *Sistemimiz Docker üzerinde çalışan 3 ayrı Akka Cluster düğümü olarak yapılandırılmıştır. İlk olarak oyun esnasında düğümlerden birini çökerterek sistemin kendini nasıl toparladığını görelim.*
>
> *Şu an oyuna devam ederken, terminalden `docker stop akka-node-2` komutunu çalıştırarak aktif düğümlerimizden birini tamamen kapatıyorum.*
>
> *Akka Cluster seed düğümümüzün (`akka-node-1`) loglarına baktığımızda, cluster'ın düğüm kaybını anında algıladığını ve `akka-node-2` üzerindeki sharded aktörleri (birimler ve yollar) aktif olan `akka-node-3` üzerine **kesintisizce göç ettirdiğini (Rebalance)** görüyoruz.*
>
> *Tarayıcıda oyuna devam edip turları bitiriyorum. Gördüğünüz gibi, fiziksel bir makinenin çökmesine rağmen oyun en ufak bir kesinti, gecikme veya veri kaybı olmadan akmaya devam ediyor!"*

> **[KONTROLLÜ AKTARIM VE EXACTLY-ONCE ŞOVU]**
> *"Şimdi sistemin durum kurtarma ve en kritik an olan oyun sonu işlemlerindeki **tam olarak bir kez (exactly-once)** işlem güvencesini kanıtlayacağız.
>
> *(SEÇENEK A — Manuel Gösterim)*
> *Frodo'yu Hüküm Dağı'na (`mount-doom`) ulaştırdık. Sol pencereden Frodo ile oyunu bitirecek olan **'DESTROY_RING'** emrini verip **Submit Order** butonuna tıklıyorum. Ancak turları sonlandırmıyorum.*
>
> *Şimdi, bu emir henüz beklemedeyken ve tur işlenmeden önce, tüm sistemin ana beyni olan ve 8080 portundan REST API geçidimizi sunan **`akka-node-1` düğümünü tamamen durduruyorum**: `docker stop akka-node-1`.*
>
> *Gördüğünüz gibi `http://localhost:8080` adresi artık tamamen kapandı ve erişilemez durumda. İşte dağıtık yedeklilik (high-availability) burada devreye giriyor.*
>
> *Panik yapmadan tarayıcımızın adres çubuğunu yedek Akka düğümümüzün portu olan **`8083`** (`akka-node-3`) olarak güncelliyorum ve her iki taraftan da yeniden bağlanıyorum.*
>
> *Haritaya baktığımızda, en ufak bir veri kaybı olmadığını, oyunun tam çöküş anındaki durumuyla yüklendiğini ve verdiğimiz `DESTROY_RING` emrinin sapasağlam yedek düğümün kuyruğunda beklediğini görüyoruz! Durumumuz Akka Persistence ve Kafka yardımıyla yedek düğümde kusursuzca geri yüklenmiştir.*
>
> *Şimdi yedek port (8083) arayüzü üzerinden her iki tarafta da **End Turn** butonuna basıyorum.*
>
> *Arka planda `WorldStateActor` singleton aktörü otomatik olarak `akka-node-3` üzerinde ayağa kalktı, tur sonunu işledi ve oyunu Özgür Halkların zaferiyle bitirdi.*
>
> *Peki bu karmaşık çökme ve göç sürecinde Kafka'ya mükerrer veri yazıldı mı? Hemen terminalden dinleyelim: `kafka-console-consumer --topic game.broadcast --from-beginning`.*
>
> *Çıktıyı incelediğimizde, oyun sonu olan `GameOver` olayının Kafka'ya **tam olarak bir kez (exactly-once)** basıldığını görüyoruz! Akka Cluster ve Kafka transaction entegrasyonu sayesinde çöküş anına rağmen hiçbir mükerrer olay oluşmamış ve mükemmel bir hata toleransı sergilenmiştir."*
>
> *(SEÇENEK B — %100 Otomatik Python Scripti Gösterimi - Tavsiye Edilen 🌟)*
> *"Hocalarım, bu çöküş anını milisaniyelik bir hassasiyetle yakalamak ve testin kesinliğini otomatize etmek amacıyla yazdığımız özel entegrasyon test scriptini çalıştırıyorum: `python scratch/test_exactly_once_crash.py`.*
>
> *Bu script sırasıyla şu adımları işletiyor:*
> * 1. Oyunu sıfırlayıp temiz bir başlangıç durumuna getiriyor.
> * 2. Frodo'ya Hüküm Dağı'na giden 7 adımlık rotayı otomatik olarak atıyor ve turları tek tek fırlatarak Frodo'yu Mount Doom'a ulaştırıyor.
> * 3. Hüküm Dağı'nda `DESTROY_RING` emrini gönderdikten sonra, tam tur işlenirken **milisaniyelik hassasiyetle `docker kill akka-node-1` komutunu göndererek sunucuyu tam kalbinden çökertiyor**!
> * 4. Cluster'ın rebalance sürecini bekledikten sonra yedek düğüme (`akka-node-3`) bağlanıyor ve oyun sonunun başarıyla yedek düğümde tamamlandığını doğruluyor.
> * 5. Son olarak çöken düğümü geri başlatıp, Kafka `game.broadcast` konusunu tarıyor ve `GameOver` olayının **tam olarak bir kez (Exactly-Once)** yazıldığını teyit ediyor.
>
> *Gördüğünüz gibi scriptimiz başarıyla tamamlandı ve ekrana **'✅ SUCCESS: Exactly-Once guarantee verified!'** onay logunu bastı.*
>
> *Bizi dinlediğiniz için teşekkür ederiz, sorularınızı yanıtlamaktan memnuniyet duyarız."*
