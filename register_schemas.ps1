$ErrorActionPreference = "Stop"

$SchemaRegistryUrl = "http://localhost:8081"
$SchemasDir = ".\kafka\schemas"

# Topic mapping
$TopicMapping = @{
    "OrderSubmitted" = "game.orders.raw"
    "OrderValidated" = "game.orders.validated"
    "DLQEntry" = "game.dlq"
    "UnitMoved" = "game.events.unit"
    "PathStatusChanged" = "game.events.path"
    "PathCorrupted" = "game.events.path.corrupted"
    "RegionControlChanged" = "game.events.region"
    "BattleResolved" = "game.events.battle"
    "RingBearerMoved" = "game.ring.position"
    "RingBearerDetected" = "game.ring.detection"
    "RingBearerSpotted" = "game.ring.spotted"
    "WorldStateSnapshot" = "game.broadcast"
    "GameOver" = "game.broadcast.gameover"
}

function Register-Schema {
    param (
        [string]$Subject,
        [string]$SchemaFile
    )
    
    $RawSchema = Get-Content -Raw $SchemaFile
    # Escape quotes and remove newlines for JSON payload
    $MinifiedSchema = $RawSchema -replace '[\r\n]', '' -replace '"', '\"'
    $Payload = "{ `"schema`": `"$MinifiedSchema`" }"
    
    $Url = "$SchemaRegistryUrl/subjects/$Subject/versions"
    Write-Host "Registering $Subject from $SchemaFile ..."
    
    try {
        $Response = Invoke-RestMethod -Uri $Url -Method Post -Body $Payload -ContentType "application/vnd.schemaregistry.v1+json"
        Write-Host "Success! ID: $($Response.id)" -ForegroundColor Green
    } catch {
        Write-Host "Failed to register $Subject" -ForegroundColor Red
        Write-Host $_.Exception.Message
        if ($_.ErrorDetails) { Write-Host $_.ErrorDetails.Message }
    }
}

# 1. Register all schemas except OrderValidated V2
Get-ChildItem $SchemasDir -Filter "*.avsc" | ForEach-Object {
    $SchemaName = $_.BaseName
    $TopicName = $TopicMapping[$SchemaName]
    
    if (-not $TopicName) {
        $TopicName = "game.events." + $SchemaName.ToLower()
    }
    
    $Subject = "$TopicName-value"
    
    if ($SchemaName -eq "OrderValidated") {
        # Create V1 dynamically
        $V2Schema = Get-Content -Raw $_.FullName
        # Remove routeRiskScore field to create V1
        # Match the field and the preceding comma
        $V1Schema = $V2Schema -replace ',\s*\{"name": "routeRiskScore"[^\}]+\}', ''
        $TempFile = [System.IO.Path]::GetTempFileName()
        Set-Content -Path $TempFile -Value $V1Schema
        
        Write-Host "--- Registering OrderValidated V1 ---" -ForegroundColor Cyan
        Register-Schema -Subject $Subject -SchemaFile $TempFile
        Remove-Item $TempFile
        
        # Now register V2
        Write-Host "--- Registering OrderValidated V2 ---" -ForegroundColor Cyan
        Register-Schema -Subject $Subject -SchemaFile $_.FullName
    } else {
        Register-Schema -Subject $Subject -SchemaFile $_.FullName
    }
}

Write-Host "All schemas registered." -ForegroundColor Green
