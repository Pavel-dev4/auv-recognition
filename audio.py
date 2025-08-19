from telegram import Update, InputFile
from telegram.ext import Application, MessageHandler, filters, ContextTypes
import os
import uuid

from faster_whisper import WhisperModel, BatchedInferencePipeline
import asyncio
import time
from functools import wraps

from multiprocessing import Process, Queue
from threading import Thread, Event
from concurrent.futures import ThreadPoolExecutor
import ffmpeg
from pydub import AudioSegment
from moviepy import *
from PIL import ImageFont, ImageDraw
from collections import defaultdict
import math
from io import BytesIO
import imageio


model = None
stop_event = Event()


async def init_model():
    global model
    model = WhisperModel("small", device="cpu")
    # model = WhisperModel("large", device="cpu", compute_type="float32")



async def recognize(args):
    try:
        filename, segments, word_timings = args
        segms, _ = await asyncio.to_thread(model.transcribe, filename, language="ru", word_timestamps=True)
        print(type(segms))
        for segment in segms:
            segments.append(segment.text)
            for word in segment.words:
                word_timings.append([word.start, word.end, word.word])
                print("[%.2fs -> %.2fs] %s" % (word.start, word.end, word.word))
    finally:
        stop_event.set()        


def run_async_in_thread(coro_func, args):
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        return loop.run_until_complete(coro_func(args))
    finally:
        loop.close()


def run_async_monitor_in_thread(coro_func, args):
    loop2 = asyncio.new_event_loop()
    asyncio.set_event_loop(loop2)
    try:
        return loop2.run_until_complete(coro_func(args))
    finally:
        loop2.close()


def timing_decorator(func):
    @wraps(func)
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE):
        start_time = time.perf_counter()
        result = await func(update, context)
        end_time = time.perf_counter()
        
        elapsed = end_time - start_time
        print(f"⏱ {func.__name__} выполнен за {elapsed:.3f} секунд")
        await context.bot.send_message(
            chat_id=update.effective_chat.id,
            text=f"Время обработки: {elapsed:.2f} сек"
        )
        return result
    return wrapper

async def edit_last_bot_message(context: ContextTypes.DEFAULT_TYPE, chat_id: int, new_text: str):
    try:
        await context.bot.edit_message_text(
            chat_id=chat_id,
            message_id=context.user_data['last_message_id'],
            text=new_text
        )
    except KeyError:
        print("Не найдено предыдущее сообщение для редактирования")
    except Exception as e:
        print(f"Ошибка редактирования: {e}")


# async def monitor_function(args):
async def monitor_function(args):
    update, context = args
    i = 0
    while not stop_event.is_set():
        progress_bar = '/' if i % 2 == 0 else '\\'
        i += 1
        await edit_last_bot_message(context, update.effective_chat.id, progress_bar)

        print("Мониторинг активен...")
        time.sleep(0.5)
    print("Мониторинг завершен")


async def audio_process(update: Update, context: ContextTypes.DEFAULT_TYPE, filename: str, words_timing: list = []):
    stop_event.clear()
    await init_model()
    message = []
    # words_timing = []
    sent_progress = await context.bot.send_message(chat_id=update.effective_chat.id, text="Начинаем распознавание!")
    context.user_data['last_message_id'] = sent_progress.message_id
    with ThreadPoolExecutor(max_workers=2) as executor:
        future = executor.submit(run_async_in_thread, recognize, [filename, message, words_timing])
        future2 = executor.submit(run_async_monitor_in_thread, monitor_function, [update, context])

    stop_event.set()

    union_message = ''
    for i in message:
        union_message += i + '\r'
    if not union_message:
        await edit_last_bot_message(context, update.effective_chat.id, 'Unrecognizable')
    else:
        await edit_last_bot_message(context, update.effective_chat.id, union_message)


async def draw_text(update, video_path, words_timing):
    output_video = "/tmp/video_subs.mp4"
    clip_duration = 4
    clip = VideoFileClip(video_path)
    duration = clip.duration
    width, height = clip.size
    duration_level = math.ceil(duration / 4)
    text_clips = []
    modified_clips = []

    text_blocks = defaultdict(list)
    for word_timing in words_timing:
        start = word_timing[0]
        start_level = round(start) // 4
        text_blocks[start_level].append(word_timing[2])
    print('HERE0')        
    start1 = time.perf_counter()
    for clip_segment in range(duration_level):
        end_duration = 4*(clip_segment + 1)
        if clip_segment == duration_level - 1:
            end_duration = duration
        if 4*clip_segment == end_duration:
            break
        cur_clip = clip.subclipped(4*clip_segment, end_duration)
        if clip_segment in text_blocks:
            words = text_blocks[clip_segment]
            txt_clip = TextClip(text = ' '.join(words), color = (0,0,0,255), bg_color=(255,255,255,100), font="/usr/share/fonts/TTF/DejaVuSansMono.ttf", duration=4,
                                size=(round(width*0.8), round(height*0.1)),  # Set width to 400, height will be determined automatically
                                method='caption', 
                                transparent=True,
                                text_align='center',
                                margin=(20, 20, 20, 20)).with_position(('center',round(height*0.7)), relative=False)
            modified_clips.append(CompositeVideoClip([cur_clip, txt_clip]))
        else:
            modified_clips.append(CompositeVideoClip([cur_clip]))
    end1 = time.perf_counter()
    print('HERE1')
    print(f"Суммирование: {end1 - start1:.6f} секунд")
    start2 = time.perf_counter()    
    video = concatenate_videoclips(modified_clips)
    end2 = time.perf_counter()
    print('HERE2', type(video))
    print(f"Суммирование: {end2 - start2:.6f} секунд")
    start3 = time.perf_counter()    

    # vd = VideoClip(video)

    buffer = BytesIO()
    # for frame in video.iter_frames(fps=30, dtype='uint8'):
    #     process.stdin.write(frame.tobytes())
    print(33333333333333333333333333333)
    # with BytesIO() as buffer:
    #     video.write_videofile(
    #         buffer,
    #         codec='libx264',
    #         fps=30,
    #         audio=False
    #     )
    video.write_videofile(buffer, codec="libx264", audio_codec="aac")
    video_bytes = buffer.getvalue()
    print(44444444444444444444444444444444444444)
    video.close()
    buffer.close()

    # vd.write_videofile(output_buffer, codec="libx264", audio_codec="aac", fps=clip.fps)
    # video_bytes = output_buffer.getvalue()

    # frames = []
    # for frame in video.iter_frames(fps=30, dtype='uint8'):
    #     frames.append(frame.tobytes())
    # video_buffer = BytesIO()
    # imageio.mimsave(video_buffer, frames, format='mp4', fps=25)
    
    # await asyncio.to_thread(video.write_videofile, output_video, codec="libx264", fps=24)
    # await asyncio.to_thread(video.write_videofile(output_video, codec="libx264", fps=24))
    end3 = time.perf_counter()
    
    
    # await update.message.reply_video(video=open(output_video, "rb"))
    print(111111111111111111111111111111)
    await update.message.reply_video(
        video=InputFile(video_bytes, filename='video.mp4'),
        caption="Видео создано с помощью MoviePy!"
    )
    print(2222222222222222222222222222222)

    # await update.message.reply_video(video=video_bytes)
    print(f"Суммирование: {end3 - start3:.6f} секунд")
        
@timing_decorator
async def handle_voice(update: Update, context: ContextTypes.DEFAULT_TYPE):
    voice = await update.message.voice.get_file()
    filename = '/tmp/1.ogg'
    await voice.download_to_drive(filename)
    await audio_process(update, context, filename)
    
    
@timing_decorator
async def handle_video(update: Update, context: ContextTypes.DEFAULT_TYPE):
    video_file = await update.message.video.get_file()
    temp_video_path = "/tmp/video.mp4"
    temp_audio_path = "/tmp/audio.mp3"
    ogg_output = "/tmp/audio.ogg"

    await video_file.download_to_drive(temp_video_path)

    try:
        words_timing = []
        (
            ffmpeg
            .input(temp_video_path)
            .output(temp_audio_path, acodec='libmp3lame', ab='192k')
            .run(overwrite_output=True, quiet=True)
        )
        AudioSegment.from_mp3(temp_audio_path).export(ogg_output, format="ogg", codec="libvorbis")
        
        await audio_process(update, context, ogg_output, words_timing)
        await draw_text(update, temp_video_path, words_timing)

    except Exception as e:
        await update.message.reply_text(f"Ошибка: {e}")



    # try:
    #     # Добавляем текст с помощью FFmpeg
    #     output_video = '/tmp/out_video.mp4'
    #     (
    #         ffmpeg.input(temp_video_path)
    #         .filter("drawtext", 
    #                 text="Ваш текст здесь",
    #                 fontfile="Arial.ttf",  # Шрифт (можно указать путь)
    #                 fontsize=56,
    #                 fontcolor="white",
    #                 x="(w-text_w)/2",    # Центрирование по горизонтали
    #                 y="h/2-text_h-10",      # 10 пикселей от нижнего края
    #                 shadowcolor="black",
    #                 shadowx=2,
    #                 shadowy=2)
    #         .output(output_video)
    #         .run(overwrite_output=True)
    #     )
        
    #     # Отправляем обработанное видео
    #     await update.message.reply_video(video=open(output_video, "rb"))
        
    # except Exception as e:
    #     await update.message.reply_text(f"Ошибка: {e}")



if __name__ == "__main__":
    TOKEN = "8302741377:AAH2Ny6eUuoH9edsSIiHVdxFl2RCatK0s7Q"

    app = Application.builder().token(TOKEN).build()
    app.add_handler(MessageHandler(filters.VOICE | filters.AUDIO, handle_voice))
    app.add_handler(MessageHandler(filters.VIDEO, handle_video))
    app.run_polling()







