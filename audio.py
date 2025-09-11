from telegram import Update, InputFile, InlineKeyboardButton, InlineKeyboardMarkup, ReplyKeyboardMarkup
from telegram.ext import Application, MessageHandler, filters, ContextTypes, CallbackQueryHandler, Defaults
import os
import uuid
from faster_whisper import WhisperModel, BatchedInferencePipeline
import asyncio
import time
from functools import wraps
from multiprocessing import Process, Queue
from threading import Thread, Event
import threading
from concurrent.futures import ThreadPoolExecutor
import ffmpeg
from pydub import AudioSegment
from moviepy.editor import *
from PIL import ImageFont, ImageDraw
from collections import defaultdict
import math
from io import BytesIO
import imageio
import io
import subprocess
import numpy as np
import imageio.v3 as iio
from concurrent.futures import ProcessPoolExecutor
import aiohttp
import aiofiles
import yadisk
from pytubefix import YouTube
import queue
from collections import deque
import logging
from dotenv import load_dotenv

logging.basicConfig(level=logging.DEBUG, filename="/tmp/audio2.0.log",filemode="w",
                    format="%(asctime)s %(levelname)s %(message)s")

model = None
load_dotenv()
TOKEN = os.getenv('TOKEN')
YADISK_TOKEN = os.getenv('YADISK_TOKEN')





class ProgressBar():
  def __init__(self, update, context):
    self.update = update
    self.context = context
    self.stop_event = Event()


  async def edit_last_bot_message(self, new_text: str):
    try:
        await self.context.bot.edit_message_text(
            chat_id=self.update.effective_chat.id,
            message_id=self.context.user_data['last_message_id'],
            text=new_text
        )
    except KeyError:
        print("Не найдено предыдущее сообщение для редактирования")
    except Exception as e:
        print(f"Ошибка редактирования: {e}")


  def run_async_in_thread(self, coro_func):
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        return loop.run_until_complete(coro_func())
    finally:
        loop.close()


  async def monitor_function(self):    
    self.stop_event.clear()
    i = 0
    while not self.stop_event.is_set():
        progress_bar = '/' if i % 2 == 0 else '\\'
        i += 1
        await self.edit_last_bot_message(progress_bar)
        time.sleep(1)

    print("Мониторинг завершен")


  async def stop_progress(self):
    self.stop_event.set()


class DownloadUrl:
  def __init__(self, url, update, context):
    self.url = url
    self.temp_video_path = '/tmp/2.mp4'
    self.temp_audio_path = '/tmp/11.mp3'
    self.output_file_path = '/tmp/1.mp4'
    self.update = update
    self.context = context
    self.best_resolution = None
    self.stop_event = threading.Event()
    self.progress_bar_event = asyncio.Event()
    self.YADISK_TOKEN = YADISK_TOKEN
    self.chat_id = self.update.effective_chat.id
    self.download_link = None


  def run_async_in_thread(self, coro_func):
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        return loop.run_until_complete(coro_func())
    finally:
        loop.close()

  def run_async_in_thread2(self, coro_func):
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        return loop.run_until_complete(coro_func())
    finally:
        loop.close()


  async def start_process(self):
    logging.debug(f"Start function start_process with params {self}")
    sent_progress = await self.context.bot.send_message(chat_id=self.update.effective_chat.id, text="Запуск!")
    self.context.user_data['last_message_id'] = sent_progress.message_id
    self.progress_bar_event.clear()
    try:
      # with ThreadPoolExecutor(max_workers=10) as executor:
      #     future = executor.submit(self.run_async_in_thread, self.youtube_process)
      #     monitor_f = executor.submit(self.run_async_in_thread2, self.monitor_function)
      
      await self.youtube_process()
      logging.debug(f"End function start_process with params {self}")
    except Exception as e:
      logging.debug(f"Error function start_process with params {self} and Exception {e}")
      print('Exception:', e)
    

  async def delete_poll_message(self):
    logging.debug(f"Start function delete_poll_message with params {self}")
    try:
        await self.context.bot.deleteMessage(
            chat_id=self.update.effective_chat.id,
            message_id=self.context.user_data['last_message_id']
        )
    except KeyError:
        print("Не найдено предыдущее сообщение для редактирования")
    except Exception as e:
        print(f"Ошибка редактирования: {e}")

  async def funcs(self):
    loop = asyncio.get_event_loop()
    loop.run_in_executor(None, self.upload_yadisk())


  def upload_yadisk(self):
    logging.debug(f"Start function upload_yadisk with params {self}")
    client = yadisk.Client(token=self.YADISK_TOKEN)
    yadisk_file_path = f'/{self.chat_id}.mp4'
    with client:
      client.upload(self.output_file_path, yadisk_file_path, overwrite=True)
      b = client.get_meta(yadisk_file_path)
      self.download_link = b['file']


  async def youtube_process(self):
    try:
      logging.debug(f"Start function youtube_process with params {self}")
      video_resolutions = await self.get_streams_resolutions()
      self.progress_bar_event.set()
      # self.progress_bar_event.clear()
      await self.choose_resolution(video_resolutions)
      await asyncio.get_event_loop().run_in_executor(None, self.waiting)
      await self.delete_poll_message()
      await self.download_video()


      await self.funcs()
      # download_link = await self.upload_yadisk()

      
      # task = loop.create_task(self.upload_yadisk())
      # download_link = loop.create_task(self.upload_yadisk())



      # await executor.add_task(self.get_streams_resolutions())
      # self.progress_bar_event.set()
      # await self.add_task( self.choose_resolution, video_resolutions)
      # await asyncio.get_event_loop().run_in_executor(None, self.waiting)
      # await executor.add_task(self.delete_poll_message)
      # await executor.add_task(self.upload_yadisk)

      await self.context.bot.send_message(chat_id=self.chat_id, text=self.download_link)
      logging.debug(f"End function youtube_process with params {self}")    
    except Exception as e:
      logging.debug(f"Error function youtube_process with params {self} with Exception e")
      print("Error:", e)


  def waiting(self):
    self.stop_event.clear()
    self.stop_event.wait()


  async def download_video(self):
    logging.debug(f"Start function download_video with params {self}")
    yt = YouTube(self.url)

    if int(self.best_resolution[:-1]) <= 360:
      video_stream = yt.streams.filter(res=self.best_resolution).first() 
      video_stream.download(output_path='/'.join(self.output_file_path.split('/')[:-1]), filename='/'.join(self.output_file_path.split('/')[-1]))
    else:
      video_stream = yt.streams.filter(res=self.best_resolution).last()
      audio_stream = yt.streams.get_audio_only()
      video_stream.download(output_path='/'.join(self.temp_video_path.split('/')[:-1]), filename='/'.join(self.temp_video_path.split('/')[-1]))
      audio_stream.download(output_path='/'.join(self.temp_audio_path.split('/')[:-1]), filename='/'.join(self.temp_audio_path.split('/')[-1]))
      await asyncio.get_event_loop().run_in_executor(None, self.add_audio_to_video)
      os.remove(self.temp_video_path)
      os.remove(self.temp_audio_path)



  async def get_streams_resolutions(self):
    logging.debug(f"Start function get_streams_resolutions with params {self}")
    yt = YouTube(self.url)
    
    print(f"📹 Название: {yt.title}")
    print(f"👤 Автор: {yt.author}")
    print(f"⏱ Длительность: {yt.length} секунд")
    print(f"👀 Просмотров: {yt.views}")

    video_stream = yt.streams.order_by("resolution")
    audio_stream = yt.streams.get_default_audio_track()
    video_resolutions = [i.resolution for i in video_stream]
    return video_resolutions



  async def choose_resolution(self, resolutions: list):
    logging.debug(f"Start function choose_resolution with params {self}")
    keyboard = []
    unique_resolutions = list(set(resolutions))
    unique_resolutions.sort(key = lambda x: int(x[:-1]), reverse=True )
    for res in unique_resolutions:
      keyboard.append([InlineKeyboardButton(res, callback_data=res)])
    
    reply_markup = InlineKeyboardMarkup(keyboard)
    sent_poll = await self.update.message.reply_text(
        "Выберите качество видео",
        reply_markup=reply_markup
    )
    self.context.user_data['last_message_id'] = sent_poll.message_id




  def add_audio_to_video(self):
    video_stream = ffmpeg.input(self.temp_video_path)
    audio_stream = ffmpeg.input(self.temp_audio_path)
    if os.path.exists(self.output_file_path):
        os.remove(self.output_file_path)
    # a = await asyncio.to_thread(ffmpeg.concat, video_stream, audio_stream, v=1, a=1)
    # b = await asyncio.to_thread(a.output, self.output_file_path)
    # await asyncio.to_thread(b.run)
    ffmpeg.concat(video_stream, audio_stream, v=1, a=1).output(self.output_file_path).run()



  def set_best_resolution(self, best_resolution):
    self.best_resolution = best_resolution
    self.stop_event.set()


class AudioRecognize():
  def __init__(self, update, context):
    self.update = update
    self.context = context
    self.file_path = os.path.join('/tmp/', f'{str(self.update.effective_chat.id)}')
    self.model = WhisperModel("small", device="cpu")
    self.chat_id = update.effective_chat.id
    self.message = None
    self.word_timings = None
    self.stop_event = threading.Event()
    self.progress_bar_event = ProgressBar(self.update, self.context)


  async def recognize(self):
    try:
      segments, word_timings = [], []
      segms, _ = await asyncio.to_thread(self.model.transcribe, self.file_path, language="ru", word_timestamps=True)
      for segment in segms:
        segments.append(segment.text)
        for word in segment.words:
          word_timings.append([word.start, word.end, word.word])
          print("[%.2fs -> %.2fs] %s" % (word.start, word.end, word.word))
    finally:
      self.message = segments
      self.word_timings = word_timings
      await self.progress_bar_event.stop_progress()

  def get_word_timings(self):
    return self.word_timings

  async def set_extension(self, ext):
    self.file_path += ext



  async def audio_process(self):
    sent_progress = await self.context.bot.send_message(chat_id=self.chat_id, text="Начинаем распознавание!")
    if self.update.message.voice:
      voice = await self.update.message.voice.get_file()
      await self.set_extension('.ogg')
    else:
      voice = await self.update.message.audio.get_file()
      await self.set_extension('.mp3')
    await voice.download_to_drive(self.file_path)
    
    self.context.user_data['last_message_id'] = sent_progress.message_id
    with ThreadPoolExecutor(max_workers=2) as executor:
        future = executor.submit(self.progress_bar_event.run_async_in_thread, self.recognize,)
        future2 = executor.submit(self.progress_bar_event.run_async_in_thread, self.progress_bar_event.monitor_function,)

    union_message = ''
    for i in self.message:
        union_message += i + '\r'

    await self.context.bot.edit_message_text(
            chat_id=self.chat_id,
            message_id=self.context.user_data['last_message_id'],
            text= union_message if union_message else 'Unrecognizable'
        )



class VideoRecognize():
  def __init__(self, update, context):
    self.update = update
    self.context = context
    self.audio_recognize = AudioRecognize(update, context)
    self.temp_video_path = '/tmp/video.mp4'
    self.temp_audio_path = '/tmp/audio.mp3'
    self.ogg_output = '/tmp/audio.ogg'
    self.clip_duration = 4
    self.progress_bar_event = ProgressBar(update, context)



    
  async def video_make(self):
    logging.debug('444444444444444')
    video_file = None
    if self.update.message.video:
      logging.debug('2222222222222222222222')
      video_file = await self.update.message.video.get_file()
      
    else:
      video_file = await self.update.message.video_note.get_file()
    logging.debug('1111111111111111111111111')
    await video_file.download_to_drive(self.temp_video_path)
    logging.debug('33333333333333333333333333333')

    try:
      words_timing = []
      await self.audio_recognize.set_extension('.mp3')
      (
          ffmpeg
          .input(self.temp_video_path)
          .output(self.audio_recognize.file_path, acodec='libmp3lame', ab='192k')
          .run(overwrite_output=True, quiet=True)
      )
      logging.debug('333333333333333')
      await self.audio_recognize.recognize()
      words_timing = self.audio_recognize.get_word_timings()
      logging.debug('44444444444444')
      output_buffer = await self.draw_text(words_timing)
      logging.debug('6666666666666')

      # await self.update.message.reply_video(video=output_buffer)
      await self.context.bot.send_video(chat_id=self.update.effective_chat.id, video=output_buffer)
    except Exception as e:
      await self.update.message.reply_text(f"Ошибка: {e}")
      await self.progress_bar_event.stop_progress()

  async def video_process(self):
    sent_progress = await self.context.bot.send_message(chat_id=self.update.effective_chat.id, text="Начинаем распознавание!")
    self.context.user_data['last_message_id'] = sent_progress.message_id
    
    await self.video_make()
    # with ThreadPoolExecutor(max_workers=2) as executor:
    #     future = executor.submit(self.progress_bar_event.run_async_in_thread, self.video_make,)
        # future2 = executor.submit(self.progress_bar_event.run_async_in_thread, self.progress_bar_event.monitor_function,)


  async def draw_text(self, words_timing):
    clip = VideoFileClip(self.temp_video_path)
    duration = clip.duration
    width, height = clip.size
    duration_level = math.ceil(duration / self.clip_duration)
    text_clips = []
    modified_clips = []

    text_blocks = defaultdict(list)
    for word_timing in words_timing:
      start = word_timing[0]
      start_level = round(start) // self.clip_duration
      text_blocks[start_level].append(word_timing[2])

    start1 = time.perf_counter()
    for clip_segment in range(duration_level):
      end_duration = self.clip_duration*(clip_segment + 1)
      if clip_segment == duration_level - 1:
        end_duration = duration
      if self.clip_duration*clip_segment == end_duration:
        break 
      # cur_clip = clip.subclipped(4*clip_segment, end_duration)  ## new version
      cur_clip = clip.subclip(4*clip_segment, end_duration)
      if clip_segment in text_blocks:
        words = text_blocks[clip_segment]
        txt_clip = TextClip(txt = ' '.join(words), color = 'black', bg_color='white', font="/usr/share/fonts/TTF/DejaVuSansMono.ttf", 
                              # Set width to 400, height will be determined automatically
                            method='caption', 
                            transparent=True,
                            align='center',
                            kerning=-2, interline=-1, size = (width*0.8, height*0.1))
        txt_clip = txt_clip.set_duration(self.clip_duration).set_position((round(width*0.1), round(height*0.8))).margin(20, color=(255, 255, 255))

        ## new version
        # txt_clip = txt_clip.set_duration(4).set_pos(('center',round(height*0.7)), relative=True)
        # txt_clip = TextClip(text = ' '.join(words), color = (0,0,0,255), bg_color=(255,255,255,150), font="/usr/share/fonts/TTF/DejaVuSansMono.ttf", duration=4,
        #                     size=(round(width*0.8), round(height*0.1)),  # Set width to 400, height will be determined automatically
        #                     method='caption', 
        #                     transparent=True,
        #                     text_align='center',
        #                     margin=(20, 20, 20, 20)).with_position(('center',round(height*0.7)), relative=False)
        modified_clips.append(CompositeVideoClip([cur_clip, txt_clip]))
      else:
        modified_clips.append(CompositeVideoClip([cur_clip]))
    end1 = time.perf_counter()
    print(f"Суммирование: {end1 - start1:.6f} секунд")
    video = concatenate_videoclips(modified_clips)
    start3 = time.perf_counter()
    frames = list(video.iter_frames())

    cpu_count = 14
    output_buffer = io.BytesIO()
    # if len(frames) < cpu_count:
    if 0 == 0:
      await asyncio.to_thread(iio.imwrite, output_buffer,
      np.array(frames),
      fps=clip.fps,
      extension='.mp4')
    else:
      cadrs = len(frames) // cpu_count
      out_chanks = []
      for i in range(cpu_count):
        chunks = frames[i*cadrs:(i+1)*cadrs]
        out_chanks.append([chunks, i, '.mp4', clip.fps])

      with ProcessPoolExecutor(max_workers=14) as executor:
        results = list(executor.map(process_chunk, out_chanks))
      results_dict = {chunk_id: data for chunk_id, data in results}

      for i in range(cpu_count):
        output_buffer.write(results_dict[i].getvalue())

    output_buffer.seek(0)
    end3 = time.perf_counter()
    await self.progress_bar_event.stop_progress()
    return output_buffer
    # await self.update.message.reply_video(video=output_buffer)
    # print(f"Суммирование: {end3 - start3:.6f} секунд")


class Handlers():
  def __init__(self):
    self.download_url = None


  async def handle_url(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
    self.download_url = DownloadUrl(url=update.message.text, update=update, context=context)
    await self.download_url.start_process()


  async def button_handler(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    user_id = query.from_user.id
    data = query.data  
    self.download_url.set_best_resolution(data)


  async def handle_voice(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
    audio_recognize = AudioRecognize(update=update, context=context)
    await audio_recognize.audio_process()


  async def handle_video(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
    video_recognize = VideoRecognize(update=update, context=context)
    await video_recognize.video_process()


  async def trash_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await context.bot.send_message(chat_id=update.effective_chat.id, text="Я принимаю только видео, аудио или ссылки на youte")


if __name__ == "__main__":
    df = Defaults(block=False)
    app = Application.builder().token(TOKEN).defaults(df).read_timeout(1000).write_timeout(1000).build()

    handlers = Handlers()
    
    app.add_handler(MessageHandler(filters.VOICE | filters.AUDIO, handlers.handle_voice))
    app.add_handler(MessageHandler(filters.VIDEO | filters.VIDEO_NOTE, handlers.handle_video))
    app.add_handler(MessageHandler(filters.Entity('url'), handlers.handle_url))
    app.add_handler(MessageHandler(filters.ALL,handlers.trash_text))

    app.add_handler(CallbackQueryHandler(handlers.button_handler))
    app.run_polling()