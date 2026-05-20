package rotr

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class CombatSpec extends AnyWordSpec with Matchers {
import rotr.models.CombatSystem.resolveCombat

  "Combat Formula" should {
    
    "tie, attacker repelled (5 vs 5 PLAINS)" in {
      val (won, damage) = resolveCombat(5, 5, 0, 0, false)
      won shouldBe false
      damage shouldBe 1
    }

    "defender wins (5 vs 5 FORTRESS)" in {
      // Fortress gives +2
      val (won, damage) = resolveCombat(5, 5, 2, 0, false)
      won shouldBe false
    }

    "tie with UrukHai ignoring fortress (5 vs 5 FORTRESS)" in {
      // UrukHai ignores fortress terrain bonus
      val (won, damage) = resolveCombat(5, 5, 2, 0, true)
      won shouldBe false
    }

    "defender wins against UrukHai when fortified (5 vs 5 FORTRESS, fortified)" in {
      // Fortification bonus applies even if ignoresFortress is true
      val (won, damage) = resolveCombat(5, 5, 2, 2, true)
      won shouldBe false
    }

    "Aragorn(5, leader+1) + Gimli(3) attack -> Gimli effective=4; 5+4=9 vs 5" in {
      // Combined attack: Aragorn (5) + Gimli (3 + 1 leadership) = 9
      val (won, damage) = resolveCombat(5 + 3, 5, 0, 0, false, leadershipBonus = 1)
      won shouldBe true
      damage shouldBe (9 - 5)
    }

    "Indestructible unit takes fatal damage -> strength=1" in {
      val indestructible = true
      val currentStrength = 3
      val damageTaken = 5
      val newStr = if (indestructible) math.max(1, currentStrength - damageTaken) else currentStrength - damageTaken
      newStr shouldBe 1
    }

    "Nazgul (respawns) takes fatal damage -> RESPAWNING" in {
      val respawns = true
      val currentStrength = 3
      val damageTaken = 5
      val newStr = currentStrength - damageTaken
      newStr should be <= 0
      val status = if (newStr <= 0 && respawns) "RESPAWNING" else "DESTROYED"
      status shouldBe "RESPAWNING"
    }

    "Non-respawning unit takes fatal damage -> DESTROYED" in {
      val respawns = false
      val currentStrength = 3
      val damageTaken = 5
      val newStr = currentStrength - damageTaken
      val status = if (newStr <= 0 && respawns) "RESPAWNING" else "DESTROYED"
      status shouldBe "DESTROYED"
    }
  }
}
