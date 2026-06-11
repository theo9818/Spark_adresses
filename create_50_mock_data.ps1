$DataDir = "C:\_ESILV\A5\Spark\theo_PAROISSIN_homework\Data_test"
$StartDate = Get-Date "2025-01-01"
$NumDays = 50

if (-not (Test-Path $DataDir)) { New-Item -Path $DataDir -ItemType Directory | Out-Null }

Write-Host "Generating mock data..."

$Addresses = @()
for ($i = 1; $i -le 100; $i++) {
    $dept = (Get-Random -Minimum 10 -Maximum 96).ToString()
    $Addresses += [PSCustomObject]@{
        uid = "uid-$i"; cle = "cle-$i"; insee = "${dept}001"; 
        commune = "Ville-$dept"; voie = "Rue-$i"; num = "$i"; 
        lon = 2.3; lat = 48.8; certif = 1
    }
}

for ($n = 0; $n -lt $NumDays; $n++) {
    $Date = $StartDate.AddDays($n).ToString("yyyy-MM-dd")
    $FilePath = Join-Path $DataDir "dump-$Date"
    
    # Evolution simple
    if ($n -eq 10) { Write-Host "Adding new addresses..."; 101..110 | % { $Addresses += [PSCustomObject]@{uid="uid-$_";cle="cle-$_";insee="75001";commune="Paris";voie="New";num="$_";lon=2.3;lat=48.8;certif=1} } }
    
    $CsvContent = @("uid_adresse;cle_interop;commune_insee;commune_nom;commune_deleguee_insee;commune_deleguee_nom;voie_nom;lieudit_complement_nom;numero;suffixe;position;x;y;long;lat;cad_parcelles;source;date_der_maj;certification_commune")
    foreach ($a in $Addresses) {
        $CsvContent += "$($a.uid);$($a.cle);$($a.insee);$($a.commune);NA;NA;$($a.voie);NA;$($a.num);NA;NA;0;0;$($a.lon);$($a.lat);NA;Etalab;$Date;$($a.certif)"
    }
    $CsvContent | Out-File -Encoding UTF8 $FilePath
    Write-Host "Day $n ($Date) done."
}
Write-Host "Success!"