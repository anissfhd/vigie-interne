# Commandes du projet sous Windows (PowerShell 5.1 ou plus) : memes commandes et meme comportement que vigie.sh.
# A lancer par .\vigie.cmd, qui ouvre ce script avec une derogation d'execution limitee a ce processus.
# Fichier en ASCII : PowerShell 5.1 lit un script sans BOM dans le code page de Windows, les accents seraient faux.
# Pas de bloc param() : les options destinees aux conteneurs (--reglage, -v, ...) arrivent intactes dans $args.
# Les arguments de docker sont passes en tableaux, jamais relus par PowerShell ; jamais de JSON en argument.

$Racine = $PSScriptRoot
$Groupes = 'collecte', 'lots', 'orchestration', 'demo', 'restitution', 'complet'
$SansBom = New-Object System.Text.UTF8Encoding $false
$Aide = @'
initialiser                 creer .env (secrets au hasard) et les dossiers
construire                  construire les images du projet
demarrer <mode> <groupe>    mode : leger ou complet ; groupe : collecte, lots, orchestration, demo, restitution, complet
travail <nom> [param=val]   lancer un travail Spark, comme le fait Airflow
outil <module> [options]    lancer un programme des sources, par exemple : outil vigie.sources.rejeu
etat | journal <service> | arreter
'@

function Stop-Vigie([string]$Message) {
    [Console]::Error.WriteLine("ERREUR : $Message")
    exit 1
}

function Get-ModeActif {
    $fichier = Join-Path $Racine '.vigie_mode'
    if (Test-Path -LiteralPath $fichier -PathType Leaf) {
        return ([string]@([IO.File]::ReadAllLines($fichier))[0]) -replace '[\r\n]', ''
    }
    return 'leger'
}

function Invoke-Docker([string[]]$Arguments = @()) {
    # Un echec arrete le script avec le code de docker, comme "set -e" dans vigie.sh : "travail" rend ainsi le code
    # du travail (0 reussi, 2 echec, 99 rien de nouveau).
    if (-not (Get-Command docker -CommandType Application -ErrorAction SilentlyContinue)) {
        Stop-Vigie 'docker introuvable : installer Docker Desktop et le demarrer'
    }
    & docker @Arguments
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

function Invoke-Compose([string[]]$Arguments = @()) {
    if (-not (Test-Path -LiteralPath (Join-Path $Racine '.env') -PathType Leaf)) {
        Stop-Vigie ".env absent : lancer d'abord .\vigie.cmd initialiser"
    }
    Invoke-Docker (@('compose', '--env-file', '.env', '--env-file', "modes/$(Get-ModeActif).env") + $Arguments)
}

function Invoke-Outils([string[]]$Arguments = @()) {
    Invoke-Compose (@('--profile', '*', 'exec', '-T', 'outils', 'python', '-m') + $Arguments)
}

function New-Hasard([int]$Taille) {
    $octets = New-Object byte[] $Taille
    $hasard = [Security.Cryptography.RandomNumberGenerator]::Create()
    try { $hasard.GetBytes($octets) } finally { $hasard.Dispose() }
    return , $octets
}

function New-Hexa([int]$Taille) {
    return -join ((New-Hasard $Taille) | ForEach-Object { $_.ToString('x2') })
}

function Initialize-Vigie {
    # Cree .env avec des secrets au hasard ; ne remplace jamais un .env existant.
    foreach ($dossier in 'donnees', 'preuves/mesures') {
        New-Item -ItemType Directory -Force -Path (Join-Path $Racine $dossier) | Out-Null
    }
    $fichierEnv = Join-Path $Racine '.env'
    if (Test-Path -LiteralPath $fichierEnv) { Write-Output '.env existe deja : rien de change.'; return }
    $lignes = foreach ($ligne in [IO.File]::ReadAllLines((Join-Path $Racine '.env.exemple'), [Text.Encoding]::UTF8)) {
        $ligne = $ligne.TrimEnd("`r")
        if ($ligne -ceq 'CLE_FERNET_AIRFLOW=') {
            $ligne + [Convert]::ToBase64String((New-Hasard 32)).Replace('+', '-').Replace('/', '_')
        }
        elseif ($ligne -ceq 'CLE_POSTES=' -or $ligne -ceq 'CLE_REGISTRE=') { $ligne + (New-Hexa 32) }
        elseif ($ligne -cmatch '^[A-Z].*=$') { $ligne + (New-Hexa 24) }
        else { $ligne }
    }
    # Fins de ligne LF et pas de BOM : Compose lit .env tel quel. .env.nouveau porte deja tous les secrets : en cas
    # d'echec, il est efface (secrets jamais servis) et le script s'arrete, sans jamais annoncer un .env cree.
    $nouveau = Join-Path $Racine '.env.nouveau'
    try {
        [IO.File]::WriteAllText($nouveau, (($lignes -join "`n") + "`n"), $SansBom)
        Move-Item -LiteralPath $nouveau -Destination $fichierEnv -Force -ErrorAction Stop
    }
    catch {
        Remove-Item -LiteralPath $nouveau -Force -ErrorAction SilentlyContinue
        Stop-Vigie ".env non cree : $($_.Exception.Message)"
    }
    Write-Output '.env cree. Ne jamais le mettre dans Git.'
}

function Start-Groupe([string]$Mode, [string]$Groupe) {
    # Arrete les services hors du groupe, demarre les autres et attend qu'ils soient prets.
    $fichierMode = Join-Path $Racine "modes/$Mode.env"
    if (-not $Mode -or -not (Test-Path -LiteralPath $fichierMode -PathType Leaf)) {
        Stop-Vigie 'mode attendu : leger ou complet'
    }
    if ($Groupes -cnotcontains $Groupe) { Stop-Vigie "groupe attendu : $($Groupes -join ' ')" }
    if ($Mode -ceq 'leger' -and $Groupe -ceq 'complet') { Stop-Vigie 'le groupe complet demande le mode complet' }
    $minimum = 0
    foreach ($ligne in [IO.File]::ReadAllLines($fichierMode)) {
        if ($ligne -cmatch '^MEMOIRE_MIN_MO=(\d+)') { $minimum = [int64]$Matches[1] }
    }
    $memoire = [int64][math]::Floor([double](@(Invoke-Docker @('info', '--format', '{{.MemTotal}}'))[0]) / 1000000)
    if ($memoire -lt $minimum) { Stop-Vigie "Docker a $memoire Mo de memoire ; le mode $Mode en demande $minimum" }
    [IO.File]::WriteAllText((Join-Path $Racine '.vigie_mode'), "$Mode`n", $SansBom)
    $voulus = @(Invoke-Compose @('--profile', $Groupe, 'config', '--services'))
    $enTrop = @(Invoke-Compose @('--profile', '*', 'ps', '--services') | Where-Object { $_ -and $voulus -cnotcontains $_ })
    if ($enTrop.Count -gt 0) { Invoke-Compose (@('--profile', '*', 'stop') + $enTrop) }
    Invoke-Compose @('--profile', $Groupe, 'up', '-d', '--wait')
    Invoke-Outils @('vigie.sources.amorcer')
}

$Commande = 'aide'
$Reste = @()
if ($args.Count -gt 0) { $Commande = [string]$args[0] }
if ($args.Count -gt 1) { $Reste = [string[]]($args[1..($args.Count - 1)]) }

Push-Location -LiteralPath $Racine  # docker compose lit compose.yaml dans le dossier courant
try {
    switch -CaseSensitive ($Commande) {
        'initialiser' { Initialize-Vigie }
        'construire' { Invoke-Compose @('--profile', '*', 'build') }
        'demarrer' { Start-Groupe ([string]$Reste[0]) ([string]$Reste[1]) }
        'arreter' { Invoke-Compose @('--profile', '*', 'stop') }
        'etat' { Invoke-Compose @('--profile', '*', 'ps', '-a'); Invoke-Docker @('stats', '--no-stream') }
        'outil' { Invoke-Outils $Reste }
        'travail' { Invoke-Outils (@('vigie.travail') + $Reste) }
        'journal' { Invoke-Compose (@('--profile', '*', 'logs', '--tail', '200') + $Reste) }
        'compose' { Invoke-Compose (@('--profile', '*') + $Reste) }
        default { Write-Output $Aide }
    }
}
finally {
    Pop-Location
}
exit 0
