package rotr.models

object CombatSystem {
  def resolveCombat(
    attackerPowerRaw: Int, 
    defenderPowerRaw: Int, 
    terrainBonus: Int, 
    fortificationBonus: Int, 
    ignoresFortress: Boolean, 
    leadershipBonus: Int = 0
  ): (Boolean, Int) = {
    val attackerPower = attackerPowerRaw + leadershipBonus
    val appliedTerrainBonus = if (ignoresFortress) 0 else terrainBonus
    val defenderPower = defenderPowerRaw + appliedTerrainBonus + fortificationBonus
    
    if (attackerPower > defenderPower) {
      val damage = attackerPower - defenderPower
      (true, damage) // attacker won, damage dealt
    } else {
      (false, 1) // attacker repelled, attacker takes 1 damage
    }
  }
}
