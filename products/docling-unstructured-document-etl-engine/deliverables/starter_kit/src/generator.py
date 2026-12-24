import os
from pathlib import Path
from reportlab.lib.pagesizes import letter
from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib import colors

def create_sample_pdf(filepath: Path, title: str, doc_type: str):
    filepath.parent.mkdir(parents=True, exist_ok=True)
    doc = SimpleDocTemplate(
        str(filepath),
        pagesize=letter,
        rightMargin=40,
        leftMargin=40,
        topMargin=40,
        bottomMargin=40
    )
    styles = getSampleStyleSheet()
    title_style = styles["Heading1"]
    title_style.textColor = colors.HexColor("#1e293b")
    
    body_style = styles["Normal"]
    body_style.fontSize = 10
    body_style.leading = 14

    elements = []
    elements.append(Paragraph(f"{title} ({doc_type.upper()})", title_style))
    elements.append(Spacer(1, 12))
    elements.append(Paragraph(
        "This enterprise document contains structured operational data, multi-line commentary, "
        "and cross-system audit metrics intended for automated extraction and lakehouse staging.", 
        body_style
    ))
    elements.append(Spacer(1, 16))

    # Generate a sample financial/operational table
    table_data = [
        ["Item Code", "Description", "Department", "Q3 Actual (USD)", "Status"],
        ["OPS-1001", "Cloud Infrastructure Storage Tier 1", "DevOps", "$42,500.00", "Approved"],
        ["OPS-1002", "Model Serving GPU Reservation", "AI/ML Core", "$118,200.50", "Approved"],
        ["OPS-1003", "Vector Database Dedicated Nodes", "Search Ops", "$28,950.00", "Pending"],
        ["HR-2041", "Specialized Data Eng Contractors", "Platform", "$64,000.00", "In-Review"],
    ]

    t = Table(table_data, colWidths=[70, 190, 80, 100, 70])
    t.setStyle(TableStyle([
        ('BACKGROUND', (0, 0), (-1, 0), colors.HexColor('#0f172a')),
        ('TEXTCOLOR', (0, 0), (-1, 0), colors.whitesmoke),
        ('ALIGN', (0, 0), (-1, -1), 'LEFT'),
        ('ALIGN', (3, 1), (3, -1), 'RIGHT'),
        ('FONTNAME', (0, 0), (-1, 0), 'Helvetica-Bold'),
        ('FONTSIZE', (0, 0), (-1, -1), 9),
        ('BOTTOMPADDING', (0, 0), (-1, 0), 6),
        ('GRID', (0, 0), (-1, -1), 0.5, colors.HexColor('#cbd5e1')),
        ('ROWBACKGROUNDS', (0, 1), (-1, -1), [colors.white, colors.HexColor('#f8fafc')])
    ]))
    elements.append(t)
    elements.append(Spacer(1, 20))
    
    elements.append(Paragraph("Operational Notes & Sign-off Criteria:", styles["Heading2"]))
    elements.append(Paragraph(
        "All variances exceeding 5% threshold require automated review flags before writing to Lakehouse tables. "
        "Extracted schemas conform to modern PyArrow schema standards.",
        body_style
    ))
    
    doc.build(elements)

def generate_all_samples(target_dir: str = "data/input"):
    out = Path(target_dir)
    docs = [
        ("quarterly_financial_report_q3.pdf", "Q3 2024 Platform Infrastructure Audit", "finance"),
        ("procurement_vendor_evaluation.pdf", "Vendor Scorecard & Logistics Assessment", "procurement"),
        ("datacenter_capacity_forecast.pdf", "2025 Compute & Topology Budget", "infrastructure")
    ]
    for filename, title, doc_type in docs:
        create_sample_pdf(out / filename, title, doc_type)
        print(f"Generated: {out / filename}")

if __name__ == "__main__":
    generate_all_samples()
