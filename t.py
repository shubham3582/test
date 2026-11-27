import re
import base64
import requests
import markdown
from bs4 import BeautifulSoup
from docx import Document
from docx.shared import Inches
from pathlib import Path

def render_mermaid_to_png(mermaid_code: str, output_path: Path):
    """Fetches a PNG rendering of the Mermaid diagram via mermaid.ink."""
    graphbytes = mermaid_code.strip().encode("utf8")
    base64_string = base64.urlsafe_b64encode(graphbytes).decode("ascii")
    url = f"https://mermaid.ink{base64_string}"
    
    response = requests.get(url)
    response.raise_for_status()
    output_path.write_bytes(response.content)

def pure_python_md_to_docx(md_path: str, docx_path: str):
    md_text = Path(md_path).read_text(encoding="utf-8")
    temp_dir = Path("temp_mermaid_imgs")
    temp_dir.mkdir(exist_ok=True)

    # 1. Pre-render Mermaid blocks and replace with standard image tags
    pattern = re.compile(r"```mermaid\s+(.*?)\s+```", re.DOTALL)
    
    def replace_mermaid(match):
        mermaid_code = match.group(1)
        img_path = temp_dir / f"diagram_{abs(hash(mermaid_code))}.png"
        render_mermaid_to_png(mermaid_code, img_path)
        return f"![Mermaid Diagram]({img_path.as_posix()})"

    processed_md = pattern.sub(replace_mermaid, md_text)

    # 2. Convert Markdown to HTML
    html = markdown.markdown(processed_md, extensions=['fenced_code', 'tables'])
    soup = BeautifulSoup(html, "html.parser")

    # 3. Build the Word document using python-docx
    doc = Document()

    for element in soup.children:
        if element.name in ["h1", "h2", "h3", "h4", "h5", "h6"]:
            level = int(element.name[1])
            doc.add_heading(element.get_text(), level=level)
            
        elif element.name == "p":
            # Check if the paragraph contains an image
            img = element.find("img")
            if img and img.get("src"):
                doc.add_picture(img["src"], width=Inches(5.5))
            else:
                doc.add_paragraph(element.get_text())
                
        elif element.name == "ul":
            for li in element.find_all("li", recursive=False):
                doc.add_paragraph(li.get_text(), style="List Bullet")
                
        elif element.name == "ol":
            for li in element.find_all("li", recursive=False):
                doc.add_paragraph(li.get_text(), style="List Number")
                
        elif element.name == "pre":
            # Handle standard non-mermaid code blocks
            p = doc.add_paragraph()
            run = p.add_run(element.get_text())
            run.font.name = "Courier New"

    doc.save(docx_path)

# Usage
pure_python_md_to_docx("input.md", "output.docx")
