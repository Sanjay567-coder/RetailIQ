$ErrorActionPreference = "Stop"

$root = "C:\hadoop"
$hadoop = Join-Path $root "bin\hadoop.cmd"
$hdfs = Join-Path $root "bin\hdfs.cmd"

$jar = "C:\hadoop\share\hadoop\tools\lib\hadoop-streaming-3.5.0.jar"

$project = "C:\RetailAnalytics"
$mapper = Join-Path $project "mapper.py"
$reducer = Join-Path $project "reducer.py"
$dataset = Join-Path $project "retail_sales.csv"

# Hadoop configuration
$env:HADOOP_USER_NAME = "sanjay"

if (!(Test-Path $hadoop)) {
    throw "Hadoop executable not found: $hadoop"
}

if (!(Test-Path $jar)) {
    throw "Hadoop Streaming JAR not found: $jar"
}

if (!(Test-Path $mapper) -or !(Test-Path $reducer)) {
    throw "Mapper or Reducer file is missing."
}

if (!(Test-Path $dataset)) {
    throw "Retail dataset not found."
}

# Ensure HDFS input directory exists
& $hdfs dfs -mkdir -p /retail/input

if ($LASTEXITCODE -ne 0) {
    throw "Unable to create HDFS input directory."
}

# Upload latest dataset
& $hdfs dfs -put -f $dataset /retail/input/retail_sales.csv

if ($LASTEXITCODE -ne 0) {
    throw "Unable to upload dataset to HDFS."
}

# Generate a unique output directory
$stamp = Get-Date -Format "yyyyMMdd-HHmmss-fff"
$output = "/retail/output-$stamp"

Write-Host "Starting Hadoop Streaming MapReduce..."
Write-Host "Input: /retail/input/retail_sales.csv"
Write-Host "Output: $output"

$jobArgs = @(
    "jar", $jar,
    "-D", "mapreduce.framework.name=local",
    "-D", "fs.defaultFS=hdfs://localhost:9000",
    "-D", "mapreduce.job.reduces=1",
    "-D", "hadoop.tmp.dir=C:/hadoop-tmp",
    "-D", "mapreduce.cluster.local.dir=C:/hadoop-tmp/mapred-local",
    "-input", "/retail/input/retail_sales.csv",
    "-output", $output,
    "-mapper", "py C:/RetailAnalytics/mapper.py",
    "-reducer", "py C:/RetailAnalytics/reducer.py"
)

& $hadoop @jobArgs

if ($LASTEXITCODE -ne 0) {
    throw "Hadoop Streaming execution failed."
}

# Retrieve Hadoop output
$outputFile = "$output/part-00000"

& $hdfs dfs -cat $outputFile | Out-File -FilePath "$project\results.txt" -Encoding ascii

if ($LASTEXITCODE -ne 0) {
    throw "Unable to retrieve MapReduce output."
}

Write-Host ""
Write-Host "MapReduce completed: $output"
Write-Host "Results saved to: $project\results.txt"