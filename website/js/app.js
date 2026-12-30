// ==========================================
// RETAILIQ - DYNAMIC ANALYTICS ENGINE
// ==========================================

let transactions = [];
let charts = {};

// Latest analytics results for dynamic report generation
let latestAnomalies = [];
let latestRecommendations = [];
let latestBackendData = null;
let backendMode = "unknown"; // "vercel" | "local" | "browser"

const REQUIRED_COLUMNS = [
    "transaction_id",
    "store_id",
    "product_id",
    "product_name",
    "category",
    "quantity",
    "unit_price",
    "timestamp"
];


// ==========================================
// CSV UPLOAD
// ==========================================

const fileInput = document.getElementById("csv-file");
const dropZone = document.getElementById("drop-zone");

fileInput.addEventListener("change", function (event) {
    if (event.target.files.length > 0) {
        processFile(event.target.files[0]);
    }
});

dropZone.addEventListener("dragover", function (event) {
    event.preventDefault();
    dropZone.style.borderColor = "#0d9488";
});

dropZone.addEventListener("dragleave", function () {
    dropZone.style.borderColor = "#b8c8d8";
});

dropZone.addEventListener("drop", function (event) {
    event.preventDefault();
    dropZone.style.borderColor = "#b8c8d8";

    const file = event.dataTransfer.files[0];

    if (file) {
        processFile(file);
    }
});


// ==========================================
// PROCESS CSV
// ==========================================

function formatLocalDate(date) {
    const year = date.getFullYear();
    const month = String(date.getMonth() + 1).padStart(2, "0");
    const day = String(date.getDate()).padStart(2, "0");
    return `${year}-${month}-${day}`;
}

function updateReportDatasetInfo(filename, validCount, invalidCount = 0, engineLabel = "") {
    const el = document.getElementById("report-dataset-info");
    if (!el) return;
    el.innerHTML = `
        <div class="info" style="margin:15px 0;">
            <strong>Active Dataset:</strong> ${escapeHTML(filename)}<br>
            <strong>Valid Transactions:</strong> ${Number(validCount).toLocaleString()}<br>
            <strong>Invalid Rows Skipped:</strong> ${Number(invalidCount).toLocaleString()}
            ${engineLabel ? `<br><strong>Engine:</strong> ${escapeHTML(engineLabel)}` : ""}
        </div>
    `;
}

function processFile(file, isDefaultLoad = false) {

    const status = document.getElementById("upload-status");

    if (!file.name.toLowerCase().endsWith(".csv")) {
        status.innerHTML = "❌ Please upload a CSV file.";
        return;
    }

    status.innerHTML = isDefaultLoad
        ? "⏳ Loading and analysing default dataset..."
        : "⏳ Validating and processing dataset...";

    Papa.parse(file, {

        header: true,
        skipEmptyLines: true,

        complete: async function (results) {

            try {

                const rawFields = (results.meta && results.meta.fields) ? results.meta.fields : [];
                if (rawFields.length === 0) {
                    throw new Error("The uploaded CSV file is empty or missing headers.");
                }

                const headers = rawFields.map(
                    column => column.trim().replace(/^\uFEFF/, "")
                );

                const missing = REQUIRED_COLUMNS.filter(
                    column => !headers.includes(column)
                );

                if (missing.length > 0) {
                    throw new Error(
                        "Missing columns: " + missing.join(", ")
                    );
                }

                const validRecords = [];
                let invalidRecords = 0;

                results.data.forEach(row => {

                    const quantity = Number(row.quantity);
                    const price = Number(row.unit_price);
                    const timestamp = new Date(row.timestamp);

                    const valid =
                        row.transaction_id &&
                        row.store_id &&
                        row.product_id &&
                        row.product_name &&
                        row.category &&
                        Number.isFinite(quantity) &&
                        quantity > 0 &&
                        Number.isInteger(quantity) &&
                        Number.isFinite(price) &&
                        price >= 0 &&
                        !isNaN(timestamp.getTime());

                    if (valid) {

                        validRecords.push({
                            transaction_id: String(row.transaction_id).trim(),
                            store_id: String(row.store_id).trim(),
                            product_id: String(row.product_id).trim(),
                            product_name: String(row.product_name).trim(),
                            category: String(row.category).trim(),
                            quantity: quantity,
                            unit_price: price,
                            timestamp: timestamp,
                            revenue: quantity * price
                        });

                    } else {
                        invalidRecords++;
                    }

                });

                if (validRecords.length === 0) {
                    throw new Error("No valid transaction records found.");
                }

                transactions = validRecords;
                latestBackendData = null;

                updateDashboard();

                status.innerHTML =
                    "✅ Dataset processed successfully!";

                document.getElementById("dataset-details").innerHTML = `
                    <div class="info">
                        <strong>File:</strong> ${escapeHTML(file.name)}<br>
                        <strong>Valid records:</strong> ${transactions.length.toLocaleString()}<br>
                        <strong>Invalid records:</strong> ${invalidRecords.toLocaleString()}<br>
                        <strong>File size:</strong> ${(file.size / 1024).toFixed(2)} KB
                    </div>
                `;

                showPreview();
                updateReportDatasetInfo(file.name, transactions.length, invalidRecords);

                if (backendMode === "vercel") {
                    if (!isDefaultLoad) {
                        await processWithVercelBackend(file);
                    }
                } else if (backendMode === "local") {
                    await uploadAndRunHadoop(file);
                }

            } catch (error) {

                status.innerHTML =
                    "❌ " + escapeHTML(error.message);

            }

        },

        error: function () {
            status.innerHTML = "❌ Unable to read the CSV file.";
        }

    });

}


// ==========================================
// HELPER FUNCTIONS
// ==========================================

// ==========================================
// HADOOP BACKEND INTEGRATION
// ==========================================

async function detectBackendMode() {
    try {
        const res = await fetch("/api/health", { cache: "no-store" });
        if (res.ok) {
            const info = await res.json();
            if (info && info.engine === "python-mapreduce") {
                return "vercel";
            }
        }
    } catch (_) {
        // Not running Vercel FastAPI backend
    }

    try {
        const res = await fetch("/api/job-status", { cache: "no-store" });
        if (res.ok) {
            return "local";
        }
    } catch (_) {
        // No backend reachable
    }

    return "browser";
}

async function processWithVercelBackend(file) {

    const status = document.getElementById("upload-status");

    try {

        status.innerHTML =
            "⚙️ Processing dataset with Python MapReduce backend...";

        const formData = new FormData();
        formData.append("file", file);

        const response = await fetch("/api/process", {
            method: "POST",
            body: formData
        });

        const result = await response.json().catch(() => ({}));

        if (!response.ok || !result.ok) {
            throw new Error(
                result.message || `Backend processing failed (HTTP ${response.status}).`
            );
        }

        latestBackendData = result;
        updateDashboardFromBackend(result);

        const summary = result.summary || {};
        const invalidRows = Number(summary.invalidRows || 0);
        const warnings = (result.validation && result.validation.warnings) || [];

        const warningHtml = warnings.length > 0
            ? `<br><small class="muted">Skipped ${invalidRows.toLocaleString()} invalid row(s). First issue: ${escapeHTML(warnings[0])}</small>`
            : "";

        status.innerHTML = `
            ✅ <strong>Python MapReduce completed successfully!</strong><br>
            Dataset: ${escapeHTML(result.filename || file.name)}<br>
            Transactions processed: ${Number(summary.totalTransactions || 0).toLocaleString()}<br>
            Total revenue: ${currency(summary.totalRevenue || 0)}${warningHtml}
        `;

        updateReportDatasetInfo(
            result.filename || file.name,
            summary.validRows || transactions.length,
            invalidRows,
            result.engineLabel || "Python MapReduce Engine"
        );

    } catch (error) {

        status.innerHTML = `
            ⚠️ <strong>Backend processing error:</strong><br>
            ${escapeHTML(error.message)}<br>
            Browser-side dashboard analysis is still available.
        `;

        console.error("Vercel backend error:", error);

    }

}

async function uploadAndRunHadoop(file) {

    const status = document.getElementById("upload-status");

    try {

        status.innerHTML =
            "â³ Uploading dataset to Hadoop backend...";

        // Read uploaded CSV
        const content = await file.text();

        // Send CSV to Python backend
        const uploadResponse = await fetch("/api/upload-csv", {
            method: "POST",
            headers: {
                "Content-Type": "application/json"
            },
            body: JSON.stringify({
                filename: file.name,
                content: content
            })
        });

        const uploadResult = await uploadResponse.json();

        if (!uploadResponse.ok || !uploadResult.ok) {
            throw new Error(
                uploadResult.message || "Backend upload failed."
            );
        }

        status.innerHTML =
            "✅ Dataset uploaded. Starting Hadoop MapReduce...";

        // Start Hadoop job
        const jobResponse = await fetch("/api/run-job", {
            method: "POST"
        });

        const jobResult = await jobResponse.json();

        if (!jobResponse.ok || !jobResult.ok) {
            throw new Error(
                jobResult.message || "Unable to start Hadoop job."
            );
        }

        status.innerHTML =
            "⚙️ Hadoop MapReduce is processing your dataset...";

        // Monitor job status
        let completed = false;

        while (!completed) {

            await new Promise(resolve => setTimeout(resolve, 3000));

            const response = await fetch("/api/job-status");
            const job = await response.json();

            if (job.status === "completed") {

                completed = true;

                // Retrieve Hadoop results
                const dataResponse = await fetch("/api/data");
                const hadoopData = await dataResponse.json();

                if (!dataResponse.ok || !hadoopData.ok) {
                    throw new Error("Unable to retrieve Hadoop results.");
                }

                const summary = hadoopData.summary;
updateDashboardFromHadoop(hadoopData);

status.innerHTML = `
    ✅ <strong>Hadoop MapReduce completed successfully!</strong><br>
    Dataset: ${escapeHTML(file.name)}<br>
    Transactions processed: ${Number(
        summary.totalTransactions
    ).toLocaleString()}<br>
    Total revenue: ${currency(summary.totalRevenue)}
`;

            } else if (job.status === "failed") {

                throw new Error(
                    job.message || "Hadoop MapReduce execution failed."
                );

            } else {

                status.innerHTML =
                    "⚙️ Hadoop MapReduce is running... Please wait.";

            }

        }

    } catch (error) {

        status.innerHTML = `
            ⚠️ <strong>Hadoop processing error:</strong><br>
            ${escapeHTML(error.message)}<br>
            Browser-side dashboard analysis is still available.
        `;

        console.error("Hadoop integration error:", error);

    }

}

function escapeHTML(value) {

    return String(value).replace(/[&<>"']/g, character => ({
        "&": "&amp;",
        "<": "&lt;",
        ">": "&gt;",
        '"': "&quot;",
        "'": "&#39;"
    })[character]);

}

function currency(value) {

    return "₹" + Number(value).toLocaleString("en-IN", {
        maximumFractionDigits: 2
    });

}

function groupBy(data, keyFunction, valueFunction) {

    const result = {};

    data.forEach(row => {

        const key = keyFunction(row);

        result[key] = (result[key] || 0) + valueFunction(row);

    });

    return result;

}

function uniqueCount(data, key) {

    return new Set(data.map(row => row[key])).size;

}


// ==========================================
// MAIN DASHBOARD UPDATE
// ==========================================

function updateDashboard(data = transactions) {

    if (data.length === 0) return;

    const revenue = data.reduce(
        (sum, row) => sum + row.revenue, 0
    );

    const transactionCount = uniqueCount(data, "transaction_id");

    const averageOrder = transactionCount
        ? revenue / transactionCount
        : 0;

    // Product analytics

    const productUnits = groupBy(
        data,
        row => row.product_name,
        row => row.quantity
    );

    const topProduct = Object.entries(productUnits)
        .sort((a, b) => b[1] - a[1])[0];

    // Store analytics

    const storeRevenue = groupBy(
        data,
        row => row.store_id,
        row => row.revenue
    );

    const storeTransactions = {};

    data.forEach(row => {

        if (!storeTransactions[row.store_id]) {
            storeTransactions[row.store_id] = new Set();
        }

        storeTransactions[row.store_id].add(row.transaction_id);

    });

    // Category analytics

    const categoryRevenue = groupBy(
        data,
        row => row.category,
        row => row.revenue
    );

// Daily analytics - use local date consistently
const dailyRevenue = groupBy(
    data,
    row => {
        const date = row.timestamp;

        const year = date.getFullYear();
        const month = String(date.getMonth() + 1).padStart(2, "0");
        const day = String(date.getDate()).padStart(2, "0");

        return `${year}-${month}-${day}`;
    },
    row => row.revenue
);

    // Hourly analytics

    const hourlyRevenue = {};

    for (let hour = 0; hour < 24; hour++) {
        hourlyRevenue[String(hour).padStart(2, "0")] = 0;
    }

    data.forEach(row => {

        const hour = String(row.timestamp.getHours()).padStart(2, "0");

        hourlyRevenue[hour] += row.revenue;

    });

    // Update KPI cards

    document.getElementById("total-revenue").textContent =
        currency(revenue);

    document.getElementById("total-transactions").textContent =
        transactionCount.toLocaleString();

    document.getElementById("average-order").textContent =
        currency(averageOrder);

    document.getElementById("top-product").textContent =
        topProduct[0];

    document.getElementById("top-product-detail").textContent =
        topProduct[1].toLocaleString() + " units sold";


    // Update charts

    renderChart(
        "dailyChart",
        Object.keys(dailyRevenue).sort(),
        Object.keys(dailyRevenue).sort().map(key => dailyRevenue[key]),
        "line",
        "Daily Revenue"
    );

    renderChart(
        "categoryChart",
        Object.keys(categoryRevenue),
        Object.values(categoryRevenue),
        "doughnut",
        "Category Revenue"
    );

    renderChart(
        "salesTrendChart",
        Object.keys(dailyRevenue).sort(),
        Object.keys(dailyRevenue).sort().map(key => dailyRevenue[key]),
        "line",
        "Revenue Trend"
    );

    renderChart(
        "hourlyChart",
        Object.keys(hourlyRevenue),
        Object.values(hourlyRevenue),
        "bar",
        "Hourly Revenue"
    );

    const productNames = Object.keys(productUnits)
        .sort((a, b) => productUnits[b] - productUnits[a])
        .slice(0, 10);

    renderChart(
        "productChart",
        productNames,
        productNames.map(name => productUnits[name]),
        "bar",
        "Product Units Sold"
    );

    updateStoreTable(storeRevenue, storeTransactions);

    populateStoreSelectors();

    generateInsights(data, dailyRevenue, storeRevenue, categoryRevenue);

latestAnomalies = runAnomalyDetection(data) || [];

latestRecommendations = generateBusinessRecommendations(
    data,
    dailyRevenue,
    storeRevenue,
    categoryRevenue,
    productUnits
) || [];

    updateCategoryOptions(categoryRevenue);

}


// ==========================================
// CHART GENERATION
// ==========================================

function renderChart(id, labels, values, type, label) {

    const canvas = document.getElementById(id);

    if (!canvas) return;

    if (charts[id]) {
        charts[id].destroy();
    }

    charts[id] = new Chart(canvas, {

        type: type,

        data: {

            labels: labels,

            datasets: [{
                label: label,
                data: values,
                backgroundColor: type === "doughnut"
                    ? [
                        "#176B87",
                        "#0D9488",
                        "#F59E0B",
                        "#6366F1",
                        "#EC4899"
                    ]
                    : "#176B87",

                borderColor: "#0D9488",
                borderWidth: 2,
                tension: 0.3
            }]

        },

        options: {

            responsive: true,
            maintainAspectRatio: true,

            plugins: {
                legend: {
                    display: type === "doughnut"
                }
            },

            scales: type === "doughnut" ? {} : {
                y: {
                    beginAtZero: true
                }
            }

        }

    });

}


// ==========================================
// STORE PERFORMANCE TABLE
// ==========================================

function updateStoreTable(revenue, transactionsByStore) {

    const tbody = document.querySelector("#store-table tbody");

    const stores = Object.keys(revenue)
        .sort((a, b) => revenue[b] - revenue[a]);

    tbody.innerHTML = stores.map(store => `

        <tr>
            <td>${escapeHTML(store)}</td>
            <td>${currency(revenue[store])}</td>
            <td>${transactionsByStore[store].size.toLocaleString()}</td>
        </tr>

    `).join("");

}


// ==========================================
// DATASET PREVIEW
// ==========================================

function showPreview() {

    const table = document.getElementById("preview-table");

    const headers = REQUIRED_COLUMNS;

    table.querySelector("thead").innerHTML = `
        <tr>
            ${headers.map(h => `<th>${escapeHTML(h)}</th>`).join("")}
        </tr>
    `;

    table.querySelector("tbody").innerHTML =
        transactions.slice(0, 10).map(row => `

            <tr>
                ${headers.map(header =>
                    `<td>${escapeHTML(
                        header === "timestamp"
                            ? row[header].toLocaleString()
                            : row[header]
                    )}</td>`
                ).join("")}
            </tr>

        `).join("");

}


// ==========================================
// SMART BUSINESS INSIGHTS
// ==========================================

function generateInsights(data, daily, stores, categories) {

    const container = document.getElementById("insights-container");

    const insights = [];

    const dailyEntries = Object.entries(daily)
        .sort((a, b) => a[0].localeCompare(b[0]));

    const totalRevenue = data.reduce(
        (sum, row) => sum + row.revenue, 0
    );

    const bestStore = Object.entries(stores)
        .sort((a, b) => b[1] - a[1])[0];

    const bestCategory = Object.entries(categories)
        .sort((a, b) => b[1] - a[1])[0];

    insights.push(
        `ðŸ† Store ${escapeHTML(bestStore[0])} leads in revenue with ${currency(bestStore[1])}.`
    );

    insights.push(
        `📊 ${escapeHTML(bestCategory[0])} is the highest-revenue category, contributing ${((bestCategory[1] / totalRevenue) * 100).toFixed(2)}% of total revenue.`
    );

    if (dailyEntries.length > 1) {

        for (let i = 1; i < dailyEntries.length; i++) {

            const previous = dailyEntries[i - 1][1];
            const current = dailyEntries[i][1];

            const change = ((current - previous) / previous) * 100;

            if (change <= -10) {

                insights.push(
                    `⚠️ Sales alert: Revenue declined by ${Math.abs(change).toFixed(2)}% on ${dailyEntries[i][0]} compared with the previous available day.`
                );

            }

        }

    }

    if (insights.length === 2) {
        insights.push(
            "✅ No daily revenue decline of 10% or more was detected."
        );
    }

    container.innerHTML = insights.map(insight => `
        <div class="insight-card">${insight}</div>
    `).join("");

}


// ==========================================
// CATEGORY FILTER OPTIONS
// ==========================================

function updateCategoryOptions(categories) {

    const select = document.getElementById("simulation-category");

    const selected = select.value;

    select.innerHTML = `<option value="ALL">All Categories</option>`;

    Object.keys(categories).forEach(category => {

        const option = document.createElement("option");

        option.value = category;
        option.textContent = category;

        select.appendChild(option);

    });

    if ([...select.options].some(option => option.value === selected)) {
        select.value = selected;
    }

}


// ==========================================
// DATE FILTERS
// ==========================================

document.getElementById("apply-filters").addEventListener(
    "click",
    function () {

        const start = document.getElementById("start-date").value;
        const end = document.getElementById("end-date").value;

        if (start && end && start > end) {
            alert("Start date cannot be after end date.");
            return;
        }

        const filtered = transactions.filter(row => {

            const date = formatLocalDate(row.timestamp);

            return (!start || date >= start) &&
                   (!end || date <= end);

        });

        if (filtered.length === 0) {
            alert("No transactions found for this date range.");
            return;
        }

        updateDashboard(filtered);

    }
);


// ==========================================
// WHAT-IF SIMULATOR
// ==========================================

document.getElementById("simulate-btn").addEventListener(
    "click",
    function () {

        if (transactions.length === 0) {
            alert("Upload a dataset first.");
            return;
        }

        const category =
            document.getElementById("simulation-category").value;

        const change = Number(
            document.getElementById("price-change").value
        );

        if (!Number.isFinite(change) || change < -100 || change > 1000) {
            alert("Enter a percentage between -100 and 1000.");
            return;
        }

        const selected = category === "ALL"
            ? transactions
            : transactions.filter(row => row.category === category);

        const originalRevenue = selected.reduce(
            (sum, row) => sum + row.revenue, 0
        );

        const newRevenue = originalRevenue * (1 + change / 100);

        const difference = newRevenue - originalRevenue;

        document.getElementById("simulation-result").innerHTML = `

            <div class="info">

                <strong>Simulation Results</strong><br>

                Original Revenue: ${currency(originalRevenue)}<br>

                Estimated Revenue: ${currency(newRevenue)}<br>

                Revenue Difference: ${currency(difference)}<br>

                Estimated Change: ${change.toFixed(2)}%

                <p class="muted">
                    Assumption: Sales quantities remain unchanged.
                    This is a mathematical scenario, not a demand forecast.
                </p>

            </div>

        `;

    }
);

// ==========================================
// LOAD DEFAULT DATASET ON WEBSITE STARTUP
// ==========================================

window.addEventListener("DOMContentLoaded", async function () {

    const status = document.getElementById("upload-status");

    status.innerHTML = "⏳ Loading original retail dataset...";

    backendMode = await detectBackendMode();

    try {

        if (backendMode === "vercel") {

            // Load pre-bundled default dataset analytics directly from FastAPI
            // without re-uploading the 6.5 MB CSV over Vercel request payload limits.
            const apiResponse = await fetch("/api/data", { cache: "no-store" });
            if (apiResponse.ok) {
                const backendData = await apiResponse.json();
                if (backendData && backendData.ok) {
                    latestBackendData = backendData;
                    updateDashboardFromBackend(backendData);
                    const s = backendData.summary || {};
                    updateReportDatasetInfo(
                        backendData.filename || "retail_sales.csv",
                        s.validRows || s.totalTransactions || 0,
                        s.invalidRows || 0,
                        backendData.engineLabel || "Python MapReduce Engine"
                    );
                    status.innerHTML = `
                        ✅ <strong>Default dataset loaded via Python MapReduce!</strong><br>
                        Transactions analysed: ${Number(s.totalTransactions || 0).toLocaleString()}<br>
                        Total revenue: ${currency(s.totalRevenue || 0)}
                    `;
                }
            }

            // Also load CSV in browser for preview, date filter, simulator & benchmarking.
            const response = await fetch("data/retail_sales.csv");
            if (response.ok) {
                const blob = await response.blob();
                const defaultFile = new File(
                    [blob],
                    "retail_sales.csv",
                    { type: "text/csv" }
                );
                Papa.parse(defaultFile, {
                    header: true,
                    skipEmptyLines: true,
                    complete: function (results) {
                        const loaded = [];
                        let invalid = 0;
                        (results.data || []).forEach(row => {
                            const quantity = Number(row.quantity);
                            const price = Number(row.unit_price);
                            const timestamp = new Date(row.timestamp);
                            if (
                                row.transaction_id && row.store_id && row.product_id &&
                                row.product_name && row.category &&
                                Number.isFinite(quantity) && quantity > 0 && Number.isInteger(quantity) &&
                                Number.isFinite(price) && price >= 0 && !isNaN(timestamp.getTime())
                            ) {
                                loaded.push({
                                    transaction_id: String(row.transaction_id).trim(),
                                    store_id: String(row.store_id).trim(),
                                    product_id: String(row.product_id).trim(),
                                    product_name: String(row.product_name).trim(),
                                    category: String(row.category).trim(),
                                    quantity: quantity,
                                    unit_price: price,
                                    timestamp: timestamp,
                                    revenue: quantity * price
                                });
                            } else {
                                invalid++;
                            }
                        });
                        if (loaded.length > 0) {
                            transactions = loaded;
                            showPreview();
                            populateStoreSelectors();
                            const categoryMap = {};
                            loaded.forEach(r => {
                                categoryMap[r.category] = (categoryMap[r.category] || 0) + r.revenue;
                            });
                            updateCategoryOptions(categoryMap);
                            document.getElementById("dataset-details").innerHTML = `
                                <div class="info">
                                    <strong>File:</strong> retail_sales.csv<br>
                                    <strong>Valid records:</strong> ${transactions.length.toLocaleString()}<br>
                                    <strong>Invalid records:</strong> ${invalid.toLocaleString()}<br>
                                    <strong>File size:</strong> ${(defaultFile.size / 1024).toFixed(2)} KB
                                </div>
                            `;
                        }
                    }
                });
            }
            return;
        }

        const response = await fetch("data/retail_sales.csv");

        if (!response.ok) {
            throw new Error("Unable to retrieve default dataset.");
        }

        const blob = await response.blob();

        const defaultFile = new File(
            [blob],
            "retail_sales.csv",
            { type: "text/csv" }
        );

        processFile(defaultFile, true);

    } catch (error) {

        status.innerHTML =
            "⚠️ Default dataset could not be loaded. Please upload a CSV manually.";

        console.error(error);

    }

});

// ==========================================
// STORE BENCHMARKING
// ==========================================

function populateStoreSelectors() {

    const stores = [...new Set(
        transactions.map(row => row.store_id)
    )].sort();

    ["store-a", "store-b"].forEach(id => {

        const select = document.getElementById(id);

        const previous = select.value;

        select.innerHTML = '<option value="">Select Store</option>';

        stores.forEach(store => {

            const option = document.createElement("option");

            option.value = store;
            option.textContent = store;

            select.appendChild(option);

        });

        if (stores.includes(previous)) {
            select.value = previous;
        }

    });

}


// Calculate store metrics

function calculateStoreMetrics(storeID) {

    const records = transactions.filter(
        row => row.store_id === storeID
    );

    const revenue = records.reduce(
        (sum, row) => sum + row.revenue, 0
    );

    const transactionCount = new Set(
        records.map(row => row.transaction_id)
    ).size;

    return {

        store: storeID,
        revenue: revenue,
        transactions: transactionCount,

        averageOrder: transactionCount
            ? revenue / transactionCount
            : 0

    };

}


// Compare two stores

document.getElementById("compare-stores").addEventListener(
    "click",
    function () {

        const storeA = document.getElementById("store-a").value;

        const storeB = document.getElementById("store-b").value;

        const output = document.getElementById(
            "store-comparison-result"
        );

        if (!storeA || !storeB) {

            output.textContent = "Please select both stores.";

            return;

        }

        if (storeA === storeB) {

            output.textContent = "Please select two different stores.";

            return;

        }

        const a = calculateStoreMetrics(storeA);

        const b = calculateStoreMetrics(storeB);

        const difference = Math.abs(a.revenue - b.revenue);

        const percentage = Math.min(a.revenue, b.revenue) > 0
            ? (difference / Math.min(a.revenue, b.revenue)) * 100
            : 0;

        const winner = a.revenue > b.revenue ? a : b;

        output.innerHTML = `

            <div class="metrics" style="margin-top:20px;">

                <div class="card">

                    <h3>${escapeHTML(a.store)}</h3>

                    <h2>${currency(a.revenue)}</h2>

                    <p>${a.transactions.toLocaleString()} transactions</p>

                    <p>Average Order: ${currency(a.averageOrder)}</p>

                </div>

                <div class="card">

                    <h3>${escapeHTML(b.store)}</h3>

                    <h2>${currency(b.revenue)}</h2>

                    <p>${b.transactions.toLocaleString()} transactions</p>

                    <p>Average Order: ${currency(b.averageOrder)}</p>

                </div>

            </div>

            <div class="info" style="margin-top:20px;">

                <strong>Benchmark Result</strong><br>

                Higher Revenue: ${escapeHTML(winner.store)}<br>

                Revenue Difference: ${currency(difference)}<br>

                Relative Difference: ${percentage.toFixed(2)}%

            </div>

        `;

        renderChart(

            "storeComparisonChart",

            [a.store, b.store],

            [a.revenue, b.revenue],

            "bar",

            "Store Revenue Comparison"

        );

    }

);

// ==========================================
// RETAILIQ - IQR ANOMALY DETECTION ENGINE
// ==========================================

function calculateQuartile(values, percentile) {

    const sorted = [...values].sort((a, b) => a - b);

    const position = (sorted.length - 1) * percentile;

    const lower = Math.floor(position);
    const upper = Math.ceil(position);

    if (lower === upper) return sorted[lower];

    return sorted[lower] +
        (sorted[upper] - sorted[lower]) * (position - lower);

}


function detectIQRAnomalies(items, metric, label) {

    if (items.length < 4) return [];

    const values = items.map(item => item.value);

    const q1 = calculateQuartile(values, 0.25);
    const q3 = calculateQuartile(values, 0.75);

    const iqr = q3 - q1;

    const lowerLimit = q1 - (1.5 * iqr);
    const upperLimit = q3 + (1.5 * iqr);

    return items
        .filter(item =>
            item.value < lowerLimit ||
            item.value > upperLimit
        )
        .map(item => ({

            name: item.name,
            metric: metric,
            value: item.value,

            direction: item.value < lowerLimit
                ? "LOW"
                : "HIGH",

            lowerLimit: lowerLimit,
            upperLimit: upperLimit,

            explanation: item.value < lowerLimit
                ? `${label} is below the statistical lower limit.`
                : `${label} exceeds the statistical upper limit.`

        }));

}


// ==========================================
// RUN ANOMALY DETECTION
// ==========================================

function runAnomalyDetection(data = transactions) {

    const anomalies = [];

    if (!data || data.length < 4) {

        document.getElementById("anomaly-container").innerHTML =
            "<p>Insufficient data for anomaly detection.</p>";

        return anomalies;

    }


    // 1. STORE REVENUE ANOMALIES

    const storeRevenue = groupBy(
        data,
        row => row.store_id,
        row => row.revenue
    );

    const storeItems = Object.entries(storeRevenue).map(
        ([name, value]) => ({ name, value })
    );

    anomalies.push(
        ...detectIQRAnomalies(
            storeItems,
            "Store Revenue",
            "Store revenue"
        )
    );


    // 2. STORE AVERAGE TRANSACTION VALUE ANOMALIES

    const storeOrders = {};

    data.forEach(row => {

        if (!storeOrders[row.store_id]) {
            storeOrders[row.store_id] = {};
        }

        if (!storeOrders[row.store_id][row.transaction_id]) {
            storeOrders[row.store_id][row.transaction_id] = 0;
        }

        storeOrders[row.store_id][row.transaction_id] += row.revenue;

    });

    const storeAverageItems = Object.entries(storeOrders).map(
        ([store, orders]) => {

            const orderValues = Object.values(orders);

            return {

                name: store,

                value: orderValues.reduce(
                    (sum, value) => sum + value, 0
                ) / orderValues.length

            };

        }
    );

    anomalies.push(
        ...detectIQRAnomalies(
            storeAverageItems,
            "Average Transaction Value",
            "Average transaction value"
        )
    );


    // 3. PRODUCT SALES QUANTITY ANOMALIES

    const productUnits = groupBy(
        data,
        row => row.product_name,
        row => row.quantity
    );

    const productItems = Object.entries(productUnits).map(
        ([name, value]) => ({ name, value })
    );

    anomalies.push(
        ...detectIQRAnomalies(
            productItems,
            "Product Sales Quantity",
            "Product sales quantity"
        )
    );


    // DISPLAY RESULTS

    displayAnomalies(anomalies);

    // Return results for dynamic report generation
    return anomalies;

}


// ==========================================
// DISPLAY ANOMALIES
// ==========================================

function displayAnomalies(anomalies) {

    const summary = document.getElementById("anomaly-summary");

    const container = document.getElementById("anomaly-container");

    const highCount = anomalies.filter(
        item => item.direction === "HIGH"
    ).length;

    const lowCount = anomalies.filter(
        item => item.direction === "LOW"
    ).length;


    summary.innerHTML = `

        <div class="metrics">

            <div class="card">
                <h3>Total Anomalies</h3>
                <h2>${anomalies.length}</h2>
            </div>

            <div class="card">
                <h3>Unusually High</h3>
                <h2>${highCount}</h2>
            </div>

            <div class="card">
                <h3>Unusually Low</h3>
                <h2>${lowCount}</h2>
            </div>

        </div>

    `;


    if (anomalies.length === 0) {

        container.innerHTML = `
            <div class="info">
                No statistical outliers were detected in this dataset.
            </div>
        `;

        return;

    }


    container.innerHTML = `

        <div style="overflow-x:auto;margin-top:20px;">

            <table>

                <thead>

                    <tr>
                        <th>Entity</th>
                        <th>Metric</th>
                        <th>Actual Value</th>
                        <th>Classification</th>
                        <th>Statistical Range</th>
                        <th>Explanation</th>
                    </tr>

                </thead>

                <tbody>

                    ${anomalies.map(item => `

                        <tr>

                            <td>${escapeHTML(item.name)}</td>

                            <td>${escapeHTML(item.metric)}</td>

                            <td>${item.metric === "Product Sales Quantity"
                                ? item.value.toLocaleString()
                                : currency(item.value)
                            }</td>

                            <td>

                                <strong style="color:${
                                    item.direction === "HIGH"
                                        ? "#dc8b18"
                                        : "#dc3545"
                                }">

                                    ${item.direction === "HIGH"
                                        ? "▲ HIGH"
                                        : "▼ LOW"
                                    }

                                </strong>

                            </td>

                            <td>

                                ${item.lowerLimit.toFixed(2)}
                                –
                                ${item.upperLimit.toFixed(2)}

                            </td>

                            <td>${escapeHTML(item.explanation)}</td>

                        </tr>

                    `).join("")}

                </tbody>

            </table>

        </div>

        <p class="muted" style="margin-top:15px;">

            Detection method: Interquartile Range (IQR).
            Statistical outliers indicate unusual observations,
            not necessarily business errors.

        </p>

    `;

}
// ==========================================
// BUSINESS RECOMMENDATION ENGINE
// ==========================================

function generateBusinessRecommendations(
    data,
    daily,
    stores,
    categories,
    products
) {
    const container = document.getElementById(
        "recommendations-container"
    );

    const summary = document.getElementById(
        "recommendation-summary"
    );

    if (!data || data.length === 0) {
        container.innerHTML = "<p>No data available.</p>";
        summary.innerHTML = "";
        return [];
    }

    const recommendations = [];

    // 1. Identify the lowest-revenue store

    const storeEntries = Object.entries(stores)
        .sort((a, b) => a[1] - b[1]);

    if (storeEntries.length > 1) {
        const lowestStore = storeEntries[0];
        const highestStore = storeEntries[storeEntries.length - 1];

        const averageRevenue = storeEntries.reduce(
            (sum, item) => sum + item[1], 0
        ) / storeEntries.length;

        if (lowestStore[1] < averageRevenue * 0.85) {
            recommendations.push({
                priority: "HIGH",
                title: "Review Low-Performing Store",
                detail: `Store ${escapeHTML(lowestStore[0])} generated ${currency(lowestStore[1])}, below the average store revenue.`,
                action: "Review local demand, product availability and promotional strategies. Compare its operations with stronger-performing stores."
            });
        }
    }

    // 2. Identify significant daily revenue declines

    const dailyEntries = Object.entries(daily)
        .sort((a, b) => a[0].localeCompare(b[0]));

    for (let i = 1; i < dailyEntries.length; i++) {
        const previous = dailyEntries[i - 1][1];
        const current = dailyEntries[i][1];

        if (previous > 0) {
            const change = ((current - previous) / previous) * 100;

            if (change <= -10) {
                recommendations.push({
                    priority: "HIGH",
                    title: "Investigate Sales Decline",
                    detail: `Revenue declined by ${Math.abs(change).toFixed(2)}% on ${dailyEntries[i][0]}.`,
                    action: "Investigate possible changes in customer demand, stock availability, operating conditions and promotional activity."
                });
            }
        }
    }

    // 3. Identify category concentration

    const totalRevenue = data.reduce(
        (sum, row) => sum + row.revenue, 0
    );

    const categoryEntries = Object.entries(categories)
        .sort((a, b) => b[1] - a[1]);

    if (categoryEntries.length > 0 && totalRevenue > 0) {
        const topCategory = categoryEntries[0];
        const share = (topCategory[1] / totalRevenue) * 100;

        if (share >= 40) {
            recommendations.push({
                priority: "MEDIUM",
                title: "Manage Category Revenue Concentration",
                detail: `${escapeHTML(topCategory[0])} contributes ${share.toFixed(2)}% of total revenue.`,
                action: "Prioritise availability and demand forecasting for this category while developing other categories to diversify revenue."
            });
        }
    }

    // 4. Identify high-demand products

    const productEntries = Object.entries(products)
        .sort((a, b) => b[1] - a[1]);

    if (productEntries.length > 0) {
        const topProduct = productEntries[0];

        recommendations.push({
            priority: "MEDIUM",
            title: "Prioritise High-Demand Product",
            detail: `${escapeHTML(topProduct[0])} is the highest-selling product with ${topProduct[1].toLocaleString()} units sold.`,
            action: "Monitor stock levels, plan replenishment and evaluate whether additional inventory is needed to meet demand."
        });
    }

    // 5. Identify unusually high-performing stores

    const storeAverage = storeEntries.length
        ? storeEntries.reduce((sum, item) => sum + item[1], 0)
            / storeEntries.length
        : 0;

    if (storeEntries.length > 0) {
        const bestStore = storeEntries[storeEntries.length - 1];

        if (bestStore[1] > storeAverage * 1.15) {
            recommendations.push({
                priority: "LOW",
                title: "Replicate Successful Store Practices",
                detail: `${escapeHTML(bestStore[0])} generated ${currency(bestStore[1])}, significantly above average store revenue.`,
                action: "Study its product mix, sales patterns and operational practices to identify strategies that could benefit other stores."
            });
        }
    }

    // Display recommendation summary

    const highCount = recommendations.filter(
        item => item.priority === "HIGH"
    ).length;

    const mediumCount = recommendations.filter(
        item => item.priority === "MEDIUM"
    ).length;

    summary.innerHTML = `
        <div class="metrics">
            <div class="card">
                <h3>Total Recommendations</h3>
                <h2>${recommendations.length}</h2>
            </div>

            <div class="card">
                <h3>High Priority</h3>
                <h2>${highCount}</h2>
            </div>

            <div class="card">
                <h3>Medium Priority</h3>
                <h2>${mediumCount}</h2>
            </div>
        </div>
    `;

    // Display recommendations

    if (recommendations.length === 0) {
        container.innerHTML = `
            <div class="insight-card">
                No major business recommendations identified
                from the current dataset.
            </div>
        `;
        return recommendations;
    }

    container.innerHTML = recommendations.map(item => `
        <div class="insight-card" style="margin-top:15px;">

            <div style="display:flex;justify-content:space-between;
                align-items:center;gap:10px;flex-wrap:wrap;">

                <h4>${item.title}</h4>

                <span style="font-weight:bold;">
                    ${item.priority} PRIORITY
                </span>

            </div>

            <p>${item.detail}</p>

            <p>
                <strong>Recommended Action:</strong>
                ${item.action}
            </p>

        </div>
  `).join("");

    // Return structured recommendations for report generation
    return recommendations;
}

// ==========================================
// RETAILIQ - DYNAMIC REPORT CENTRE
// ==========================================

// Convert data into downloadable CSV format
function downloadCSV(filename, headers, rows) {

    if (!rows || rows.length === 0) {
        alert("No data available to generate this report.");
        return;
    }

    const escapeCSV = value => {
        const text = String(value ?? "");
        return `"${text.replace(/"/g, '""')}"`;
    };

    const csvContent = [
        headers.map(escapeCSV).join(","),
        ...rows.map(row => row.map(escapeCSV).join(","))
    ].join("\n");

    const blob = new Blob(
        ["\uFEFF" + csvContent],
        { type: "text/csv;charset=utf-8;" }
    );

    const url = URL.createObjectURL(blob);

    const link = document.createElement("a");
    link.href = url;
    link.download = filename;

    document.body.appendChild(link);
    link.click();
    document.body.removeChild(link);

    URL.revokeObjectURL(url);

    document.getElementById("report-download-status").innerHTML =
        `<p style="color:green;">
            Successfully generated ${filename}
        </p>`;
}


// ==========================================
// GENERATE REPORT DATA
// ==========================================

async function generateReport(type) {

    if (backendMode === "vercel" && latestBackendData) {
        try {
            const response = await fetch(`/api/report/${encodeURIComponent(type)}`, {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify(latestBackendData)
            });

            if (response.ok) {
                const blob = await response.blob();
                const disposition = response.headers.get("Content-Disposition") || "";
                const match = disposition.match(/filename="?([^"]+)"?/i);
                const filename = match ? match[1] : `${type}_report.csv`;

                const url = URL.createObjectURL(blob);
                const link = document.createElement("a");
                link.href = url;
                link.download = filename;
                document.body.appendChild(link);
                link.click();
                document.body.removeChild(link);
                URL.revokeObjectURL(url);

                document.getElementById("report-download-status").innerHTML =
                    `<p style="color:green;">Successfully generated ${escapeHTML(filename)}</p>`;
                return;
            }
        } catch (err) {
            console.warn("Backend report download failed, falling back to browser CSV:", err);
        }
    }

    if (!transactions || transactions.length === 0) {
        alert("Please load a retail dataset first.");
        return;
    }

    const grouped = {};

    // STORE PERFORMANCE REPORT
    if (type === "stores") {

        transactions.forEach(row => {

            const id = row.store_id;

            if (!grouped[id]) {
                grouped[id] = {
                    revenue: 0,
                    transactions: new Set()
                };
            }

            grouped[id].revenue += row.revenue;
            grouped[id].transactions.add(row.transaction_id);

        });

        const rows = Object.entries(grouped)
            .map(([store, data]) => [
                store,
                data.revenue,
                data.transactions.size,
                data.revenue / data.transactions.size
            ])
            .sort((a, b) => b[1] - a[1]);

        downloadCSV(
            "store_performance_report.csv",
            ["Store ID", "Revenue", "Transactions", "Average Order Value"],
            rows
        );
    }


    // PRODUCT PERFORMANCE REPORT
    else if (type === "products") {

        transactions.forEach(row => {

            const id = row.product_id;

            if (!grouped[id]) {
                grouped[id] = {
                    name: row.product_name,
                    quantity: 0,
                    revenue: 0
                };
            }

            grouped[id].quantity += row.quantity;
            grouped[id].revenue += row.revenue;

        });

        const rows = Object.values(grouped)
            .map(item => [
                item.name,
                item.quantity,
                item.revenue
            ])
            .sort((a, b) => b[2] - a[2]);

        downloadCSV(
            "product_performance_report.csv",
            ["Product", "Units Sold", "Revenue"],
            rows
        );
    }


    // CATEGORY ANALYSIS REPORT
    else if (type === "categories") {

        transactions.forEach(row => {

            const category = row.category;

            grouped[category] =
                (grouped[category] || 0) + row.revenue;

        });

        const totalRevenue = Object.values(grouped)
            .reduce((sum, value) => sum + value, 0);

        const rows = Object.entries(grouped)
            .map(([category, revenue]) => [
                category,
                revenue,
                totalRevenue
                    ? (revenue / totalRevenue) * 100
                    : 0
            ])
            .sort((a, b) => b[1] - a[1]);

        downloadCSV(
            "category_analysis_report.csv",
            ["Category", "Revenue", "Revenue Share (%)"],
            rows
        );
    }


    // DAILY SALES REPORT
    else if (type === "daily") {

        transactions.forEach(row => {

            const date = row.timestamp;

            const key = [
                date.getFullYear(),
                String(date.getMonth() + 1).padStart(2, "0"),
                String(date.getDate()).padStart(2, "0")
            ].join("-");

            grouped[key] =
                (grouped[key] || 0) + row.revenue;

        });

        const sortedDates = Object.keys(grouped).sort();

        const rows = sortedDates.map((date, index) => {

            const revenue = grouped[date];

            const previousRevenue =
                index > 0 ? grouped[sortedDates[index - 1]] : null;

            const change = previousRevenue
                ? ((revenue - previousRevenue) / previousRevenue) * 100
                : null;

            return [
                date,
                revenue,
                change === null ? "N/A" : change.toFixed(2)
            ];

        });

        downloadCSV(
            "daily_sales_report.csv",
            ["Date", "Revenue", "Change (%)"],
            rows
        );
    }


    // ANOMALY DETECTION REPORT
    else if (type === "anomalies") {

        const rows = latestAnomalies.map(item => [
            item.name,
            item.metric,
            item.value,
            item.direction,
            item.lowerLimit,
            item.upperLimit,
            item.explanation
        ]);

        downloadCSV(
            "anomaly_detection_report.csv",
            [
                "Name",
                "Metric",
                "Actual Value",
                "Direction",
                "Lower Limit",
                "Upper Limit",
                "Explanation"
            ],
            rows
        );
    }


    // BUSINESS RECOMMENDATIONS REPORT
    else if (type === "recommendations") {

        const rows = latestRecommendations.map(item => [
            item.priority,
            item.title,
            item.detail,
            item.action
        ]);

        downloadCSV(
            "business_recommendations_report.csv",
            ["Priority", "Title", "Details", "Recommended Action"],
            rows
        );
    }

    else {
        alert("Invalid report selection.");
    }

}


// ==========================================
// REPORT CENTRE BUTTON EVENTS
// ==========================================

document.querySelectorAll(".download-report").forEach(button => {

    button.addEventListener("click", function () {

        const reportType = this.dataset.report;

        generateReport(reportType);

    });

});

// ==========================================
// HADOOP MAPREDUCE DASHBOARD INTEGRATION
// ==========================================

function updateDashboardFromHadoop(hadoopData) {

    if (!hadoopData || !hadoopData.summary) {
        console.error("Invalid Hadoop dashboard data.");
        return;
    }

    const summary = hadoopData.summary;

    // --------------------------------------
    // 1. UPDATE KPI CARDS
    // --------------------------------------

    const totalRevenue = Number(summary.totalRevenue) || 0;
    const totalTransactions = Number(summary.totalTransactions) || 0;

    const averageOrder = totalTransactions > 0
        ? totalRevenue / totalTransactions
        : 0;

    const topProduct = [...hadoopData.products]
        .sort((a, b) => Number(b.value) - Number(a.value))[0];

    document.getElementById("total-revenue").textContent =
        currency(totalRevenue);

    document.getElementById("total-transactions").textContent =
        totalTransactions.toLocaleString();

    document.getElementById("average-order").textContent =
        currency(averageOrder);

    if (topProduct) {

        document.getElementById("top-product").textContent =
            topProduct.name;

        document.getElementById("top-product-detail").textContent =
            Number(topProduct.value).toLocaleString() + " units sold";

    }


    // --------------------------------------
    // 2. DAILY REVENUE CHART
    // --------------------------------------

    const daily = [...hadoopData.daily]
        .sort((a, b) => a.name.localeCompare(b.name));

    renderChart(
        "dailyChart",
        daily.map(item => item.name),
        daily.map(item => Number(item.value)),
        "line",
        "Daily Revenue (Hadoop)"
    );


    // --------------------------------------
    // 3. CATEGORY REVENUE CHART
    // --------------------------------------

    renderChart(
        "categoryChart",
        hadoopData.categories.map(item => item.name),
        hadoopData.categories.map(item => Number(item.value)),
        "doughnut",
        "Category Revenue (Hadoop)"
    );


    // --------------------------------------
    // 4. REVENUE TREND CHART
    // --------------------------------------

    renderChart(
        "salesTrendChart",
        daily.map(item => item.name),
        daily.map(item => Number(item.value)),
        "line",
        "Revenue Trend (Hadoop)"
    );


    // --------------------------------------
    // 5. HOURLY REVENUE CHART
    // --------------------------------------

    const hourly = [...hadoopData.hourly]
        .sort((a, b) => Number(a.name) - Number(b.name));

    renderChart(
        "hourlyChart",
        hourly.map(item => item.name + ":00"),
        hourly.map(item => Number(item.value)),
        "bar",
        "Hourly Revenue (Hadoop)"
    );


    // --------------------------------------
    // 6. TOP PRODUCT CHART
    // --------------------------------------

    const products = [...hadoopData.products]
        .sort((a, b) => Number(b.value) - Number(a.value))
        .slice(0, 10);

    renderChart(
        "productChart",
        products.map(item => item.name),
        products.map(item => Number(item.value)),
        "bar",
        "Product Units Sold (Hadoop)"
    );


    console.log("Dashboard updated using Hadoop MapReduce results.");

}

// ==========================================
// VERCEL PYTHON MAPREDUCE DASHBOARD UPDATER
// ==========================================

function updateDashboardFromBackend(data) {

    if (!data || !data.summary) {
        console.error("Invalid backend dashboard data.");
        return;
    }

    const summary = data.summary;
    const totalRevenue = Number(summary.totalRevenue) || 0;
    const totalTransactions = Number(summary.totalTransactions) || 0;
    const averageOrder = Number(summary.averageOrderValue) || (totalTransactions > 0 ? totalRevenue / totalTransactions : 0);

    // 1. Update KPI cards
    document.getElementById("total-revenue").textContent = currency(totalRevenue);
    document.getElementById("total-transactions").textContent = totalTransactions.toLocaleString();
    document.getElementById("average-order").textContent = currency(averageOrder);

    const sortedProducts = [...(data.products || [])].sort((a, b) => Number(b.value) - Number(a.value));
    const topProduct = sortedProducts[0];
    if (topProduct) {
        document.getElementById("top-product").textContent = topProduct.name;
        document.getElementById("top-product-detail").textContent =
            Number(topProduct.value).toLocaleString() + " units sold";
    }

    // 2. Update all 5 charts
    const daily = [...(data.daily || [])].sort((a, b) => a.name.localeCompare(b.name));
    renderChart("dailyChart", daily.map(i => i.name), daily.map(i => Number(i.value)), "line", "Daily Revenue");
    renderChart("salesTrendChart", daily.map(i => i.name), daily.map(i => Number(i.value)), "line", "Revenue Trend");

    const categories = data.categories || [];
    renderChart("categoryChart", categories.map(i => i.name), categories.map(i => Number(i.value)), "doughnut", "Category Revenue");

    const hourly = [...(data.hourly || [])].sort((a, b) => Number(a.name) - Number(b.name));
    renderChart("hourlyChart", hourly.map(i => i.name + ":00"), hourly.map(i => Number(i.value)), "bar", "Hourly Revenue");

    const topProducts = sortedProducts.slice(0, 10);
    renderChart("productChart", topProducts.map(i => i.name), topProducts.map(i => Number(i.value)), "bar", "Product Units Sold");

    // 3. Update Store Performance Rankings table
    const storeTbody = document.querySelector("#store-table tbody");
    if (storeTbody && Array.isArray(data.stores)) {
        const sortedStores = [...data.stores].sort((a, b) => Number(b.value) - Number(a.value));
        storeTbody.innerHTML = sortedStores.map(store => `
            <tr>
                <td>${escapeHTML(store.name)}</td>
                <td>${currency(store.value)}</td>
                <td>${Number(store.transactions || 0).toLocaleString()}</td>
            </tr>
        `).join("");
    }

    // 4. Update Category Simulator options
    const categoryMap = {};
    categories.forEach(item => { categoryMap[item.name] = Number(item.value); });
    updateCategoryOptions(categoryMap);

    // 5. Update Smart Insights
    const insightsContainer = document.getElementById("insights-container");
    if (insightsContainer && Array.isArray(data.insights)) {
        insightsContainer.innerHTML = data.insights.map(text => `
            <div class="insight-card">${escapeHTML(text)}</div>
        `).join("");
    }

    // 6. Update Statistical Anomaly Detection
    if (Array.isArray(data.anomalies)) {
        latestAnomalies = data.anomalies;
        displayAnomalies(data.anomalies);
    }

    // 7. Update Business Recommendations
    if (Array.isArray(data.recommendations)) {
        latestRecommendations = data.recommendations;
        const recSummary = document.getElementById("recommendation-summary");
        const recContainer = document.getElementById("recommendations-container");
        const highCount = data.recommendations.filter(item => item.priority === "HIGH").length;
        const mediumCount = data.recommendations.filter(item => item.priority === "MEDIUM").length;

        if (recSummary) {
            recSummary.innerHTML = `
                <div class="metrics">
                    <div class="card">
                        <h3>Total Recommendations</h3>
                        <h2>${data.recommendations.length}</h2>
                    </div>
                    <div class="card">
                        <h3>High Priority</h3>
                        <h2>${highCount}</h2>
                    </div>
                    <div class="card">
                        <h3>Medium Priority</h3>
                        <h2>${mediumCount}</h2>
                    </div>
                </div>
            `;
        }

        if (recContainer) {
            if (data.recommendations.length === 0) {
                recContainer.innerHTML = `
                    <div class="insight-card">
                        No major business recommendations identified from the current dataset.
                    </div>
                `;
            } else {
                recContainer.innerHTML = data.recommendations.map(item => `
                    <div class="insight-card" style="margin-top:15px;">
                        <div style="display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap;">
                            <h4>${escapeHTML(item.title)}</h4>
                            <span style="font-weight:bold;">${escapeHTML(item.priority)} PRIORITY</span>
                        </div>
                        <p>${escapeHTML(item.detail)}</p>
                        <p><strong>Recommended Action:</strong> ${escapeHTML(item.action)}</p>
                    </div>
                `).join("");
            }
        }
    }

    console.log("Dashboard updated using Python MapReduce backend.");
}
