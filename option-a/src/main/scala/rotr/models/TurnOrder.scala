package rotr.models

case class TurnOrder(
  playerId: String,
  unitId: String,
  orderType: String,
  payload: String,
  turn: Int
)
