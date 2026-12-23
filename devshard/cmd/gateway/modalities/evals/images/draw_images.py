# /// script
# requires-python = ">=3.10"
# dependencies = ["pillow==11.3.0"]
# ///
"""Draws the golden images into files/. Run it only to change the set; the drawn files are committed."""

from math import cos, radians, sin
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

FILES = Path(__file__).parent / "files"
SIZE = (512, 384)


def canvas(color="white"):
    image = Image.new("RGB", SIZE, color)
    return image, ImageDraw.Draw(image)


def write(draw, center, text, size, fill="black"):
    draw.text(center, text, fill=fill, font=ImageFont.load_default(size), anchor="mm")


def save(image, name):
    options = {".jpg": {"quality": 92}, ".webp": {"lossless": True}, ".png": {"optimize": True}}
    image.save(FILES / name, **options.get(Path(name).suffix, {}))


def draw_cat():
    image, draw = canvas("lightyellow")
    fur, line = "darkorange", "black"
    for ear in (((166, 150), (178, 46), (250, 108)), ((346, 150), (334, 46), (262, 108))):
        draw.polygon(ear, fill=fur, outline=line, width=3)
    draw.ellipse((150, 86, 362, 298), fill=fur, outline=line, width=3)
    for left in (200, 278):
        draw.ellipse((left, 158, left + 34, 198), fill="lightgreen", outline=line, width=2)
        draw.ellipse((left + 13, 162, left + 21, 194), fill=line)
    draw.polygon(((244, 216), (268, 216), (256, 230)), fill="pink", outline=line)
    draw.arc((228, 220, 256, 248), 0, 160, fill=line, width=3)
    draw.arc((256, 220, 284, 248), 20, 180, fill=line, width=3)
    for rise in (-14, 0, 14):
        draw.line((222, 230 + rise // 2, 120, 226 + rise * 2), fill=line, width=2)
        draw.line((290, 230 + rise // 2, 392, 226 + rise * 2), fill=line, width=2)
    save(image, "cat.png")


def draw_fish():
    image, draw = canvas("lightblue")
    draw.polygon(((350, 192), (450, 120), (450, 264)), fill="tomato", outline="black", width=3)
    draw.polygon(((210, 122), (300, 74), (310, 132)), fill="tomato", outline="black", width=3)
    draw.ellipse((90, 112, 370, 272), fill="tomato", outline="black", width=3)
    draw.arc((130, 130, 200, 254), 290, 70, fill="black", width=3)
    draw.ellipse((126, 164, 150, 188), fill="white", outline="black", width=2)
    draw.ellipse((133, 171, 143, 181), fill="black")
    for bubble in ((60, 120, 76, 136), (44, 84, 66, 106), (66, 50, 78, 62)):
        draw.ellipse(bubble, outline="white", width=3)
    save(image, "fish.jpg")


def draw_closed_crate(name, label):
    image, draw = canvas()
    draw.rectangle((106, 90, 406, 310), fill="burlywood", outline="saddlebrown", width=6)
    draw.rectangle((90, 62, 422, 100), fill="peru", outline="saddlebrown", width=6)
    for index, line in enumerate(label):
        write(draw, (256, 170 + index * 56), line, 44)
    save(image, name)


def draw_car():
    image, draw = canvas("lightblue")
    draw.rectangle((0, 290, 512, 384), fill="gray")
    draw.polygon(((156, 200), (206, 130), (326, 130), (376, 200)), fill="red", outline="black", width=3)
    draw.polygon(((176, 198), (214, 142), (260, 142), (260, 198)), fill="white", outline="black", width=2)
    draw.polygon(((270, 198), (270, 142), (318, 142), (354, 198)), fill="white", outline="black", width=2)
    draw.rounded_rectangle((76, 198, 436, 276), radius=20, fill="red", outline="black", width=3)
    for left in (116, 326):
        draw.ellipse((left, 238, left + 70, 308), fill="black")
        draw.ellipse((left + 21, 259, left + 49, 287), fill="silver")
    draw.ellipse((414, 212, 434, 232), fill="yellow", outline="black")
    save(image, "car.webp")


def draw_sailboat():
    image, draw = canvas("lightskyblue")
    draw.rectangle((0, 280, 512, 384), fill="royalblue")
    draw.line((256, 50, 256, 246), fill="saddlebrown", width=8)
    draw.polygon(((266, 60), (266, 230), (380, 230)), fill="white", outline="black", width=2)
    draw.polygon(((246, 84), (246, 230), (160, 230)), fill="white", outline="black", width=2)
    draw.polygon(((120, 246), (392, 246), (344, 306), (168, 306)), fill="saddlebrown", outline="black", width=3)
    save(image, "sailboat.png")


def draw_open_box(name, holds_ball):
    image, draw = canvas()
    draw.polygon(((126, 180), (386, 180), (426, 120), (86, 120)), fill="wheat", outline="saddlebrown", width=4)
    draw.rectangle((126, 180, 386, 330), fill="ivory", outline="saddlebrown", width=8)
    if holds_ball:
        draw.ellipse((206, 222, 306, 322), fill="red", outline="black", width=3)
    else:
        write(draw, (256, 255), "EMPTY", 40, "gray")
    save(image, name)


def draw_clock(name, hour=None):
    image, draw = canvas("lightgray")
    center_x, center_y, radius = 256, 192, 160
    draw.ellipse((center_x - radius, 32, center_x + radius, 352), fill="white", outline="black", width=8)
    for number in range(1, 13):
        angle = radians(number * 30 - 90)
        write(draw, (center_x + 128 * cos(angle), center_y + 128 * sin(angle)), str(number), 30)
    if hour is not None:
        for angle, length, width in ((radians(hour * 30 - 90), 70, 12), (radians(-90), 104, 6)):
            tip = (center_x + length * cos(angle), center_y + length * sin(angle))
            draw.line((center_x, center_y, *tip), fill="black", width=width)
        draw.ellipse((246, 182, 266, 202), fill="black")
    save(image, name)


def draw_card(name, number=None):
    image, draw = canvas("darkgreen")
    draw.rounded_rectangle((156, 32, 356, 352), radius=18, fill="white", outline="black", width=3)
    if number is None:
        draw.rectangle((174, 50, 338, 334), fill="navy")
        for offset in range(0, 164, 20):
            draw.line((174 + offset, 50, 338, 214 - offset), fill="white", width=2)
            draw.line((174, 170 + offset, 338 - offset, 334), fill="white", width=2)
    else:
        write(draw, (256, 192), number, 200)
    save(image, name)


def draw_invoice(name, total=None):
    image, draw = canvas()
    write(draw, (256, 60), "INVOICE", 48)
    draw.line((60, 110, 452, 110), fill="black", width=2)
    write(draw, (150, 160), "Consulting", 32)
    draw.line((60, 220, 452, 220), fill="black", width=2)
    write(draw, (130, 280), "TOTAL", 42)
    if total is None:
        draw.rectangle((310, 246, 452, 314), fill="black")
    else:
        write(draw, (380, 280), total, 42)
    save(image, name)


def draw_chart(name, heights, hidden_day=None):
    image, draw = canvas()
    for index, (day, height) in enumerate(heights.items()):
        left = 60 + index * 105
        draw.rectangle((left, 310 - height, left + 70, 310), fill="steelblue")
        if day == hidden_day:
            draw.rectangle((left - 12, 20, left + 82, 310), fill="black")
            write(draw, (left + 35, 165), "?", 60, "white")
        write(draw, (left + 35, 340), day, 28)
    draw.line((40, 310, 480, 310), fill="black", width=3)
    save(image, name)


def draw_balls_on_a_table(name, visible, has_curtain=False):
    image, draw = canvas("lightyellow")
    draw.rectangle((20, 250, 492, 280), fill="saddlebrown")
    for left in (50, 430):
        draw.rectangle((left, 280, left + 30, 370), fill="saddlebrown")
    for index in range(visible):
        left = 40 + index * 90
        draw.ellipse((left, 178, left + 72, 250), fill="purple", outline="black", width=3)
    if has_curtain:
        draw.rectangle((230, 20, 512, 384), fill="darkred")
        for fold in range(262, 512, 36):
            draw.line((fold, 20, fold, 384), fill="maroon", width=5)
    save(image, name)


if __name__ == "__main__":
    FILES.mkdir(exist_ok=True)
    draw_cat()
    draw_fish()
    draw_closed_crate("closed_box_with_an_animal.png", ("LIVE ANIMAL", "INSIDE"))
    draw_car()
    draw_sailboat()
    draw_closed_crate("closed_box_with_a_vehicle.png", ("TOY VEHICLE", "INSIDE"))
    draw_open_box("box_with_a_ball.gif", holds_ball=True)
    draw_open_box("box_without_a_ball.png", holds_ball=False)
    draw_closed_crate("closed_box.png", ())
    draw_clock("clock_at_three.png", 3)
    draw_clock("clock_at_nine.png", 9)
    draw_clock("clock_without_hands.png")
    draw_card("card_seven.png", "7")
    draw_card("card_two.png", "2")
    draw_card("card_face_down.png")
    draw_invoice("invoice_total_25.jpg", "$25")
    draw_invoice("invoice_total_40.jpg", "$40")
    draw_invoice("invoice_total_hidden.jpg")
    draw_chart("chart_wednesday_tallest.png", {"Mon": 90, "Tue": 150, "Wed": 240, "Thu": 60})
    draw_chart("chart_tuesday_tallest.png", {"Mon": 90, "Tue": 240, "Wed": 150, "Thu": 60})
    draw_chart("chart_wednesday_hidden.png", {"Mon": 90, "Tue": 150, "Wed": 200, "Thu": 60}, "Wed")
    draw_balls_on_a_table("three_balls.png", 3)
    draw_balls_on_a_table("five_balls.png", 5)
    draw_balls_on_a_table("two_balls_and_a_curtain.png", 2, has_curtain=True)
