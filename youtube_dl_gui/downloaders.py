#!/usr/bin/env python2
# -*- coding: utf-8 -*-

"""Python module to download videos.

This module contains the actual downloaders responsible
for downloading the video files.

"""

from __future__ import unicode_literals

import re
import os
import sys
import locale
import signal
import subprocess
import time

from time import sleep
from Queue import Queue
from threading import Thread

from .utils import convert_item


class PipeReader(Thread):
    """Helper class to avoid deadlocks when reading from subprocess pipes.

    This class uses python threads and queues in order to read from subprocess
    pipes in an asynchronous way.

    Attributes:
        WAIT_TIME (float): Time in seconds to sleep.

    Args:
        queue (Queue.Queue): Python queue to store the output of the subprocess.

    Warnings:
        All the operations are based on 'str' types. The caller has to convert
        the queued items back to 'unicode' if he needs to.

    """

    WAIT_TIME = 0.1

    def __init__(self, queue):
        super(PipeReader, self).__init__()
        self._filedescriptor = None
        self._running = True
        self._queue = queue

        self.start()

    def run(self):
        # Flag to ignore specific lines
        ignore_line = False

        while self._running:
            if self._filedescriptor is not None:
                for line in iter(self._filedescriptor.readline, str('')):
                    # Ignore ffmpeg stderr
                    if str('ffmpeg version') in line:
                        ignore_line = True

                    if not ignore_line:
                        self._queue.put_nowait(line)

                self._filedescriptor = None
                ignore_line = False

            sleep(self.WAIT_TIME)

    def attach_filedescriptor(self, filedesc):
        """Attach a filedescriptor to the PipeReader. """
        self._filedescriptor = filedesc

    def join(self, timeout=None):
        self._running = False
        super(PipeReader, self).join(timeout)


class YoutubeDLDownloader(object):

    """Python class for downloading videos using youtube-dl & subprocess.

    Attributes:
        OK, ERROR, STOPPED, ALREADY, FILESIZE_ABORT, WARNING (int): Integers
            that describe the return code from the download() method. The
            larger the number the higher is the hierarchy of the code.
            Codes with smaller hierachy cannot overwrite codes with higher
            hierarchy.

    Args:
        youtubedl_path (string): Absolute path to youtube-dl binary.

        data_hook (function): Optional callback function to retrieve download
            process data.

        log_data (function): Optional callback function to write data to
            the log file.

    Warnings:
        The caller is responsible for calling the close() method after he has
        finished with the object in order for the object to be able to properly
        close down itself.

    Example:
        How to use YoutubeDLDownloader from a python script.

            from downloaders import YoutubeDLDownloader

            def data_hook(data):
                print data

            downloader = YoutubeDLDownloader('/usr/bin/youtube-dl', data_hook)

            downloader.download(<URL STRING>, ['-f', 'flv'])

    """

    OK = 0
    WARNING = 1
    ERROR = 2
    FILESIZE_ABORT = 3
    ALREADY = 4
    STOPPED = 5

    def __init__(self, youtubedl_path, data_hook=None, log_data=None):
        self.youtubedl_path = youtubedl_path
        self.data_hook = data_hook
        self.log_data = log_data

        self._return_code = self.OK
        self._proc = None

        self._stderr_queue = Queue()
        self._stderr_reader = PipeReader(self._stderr_queue)

    def download(self, url, options, use_python_source):
        """Download url using given options.

        Args:
            url (string): URL string to download.
            options (list): Python list that contains youtube-dl options.

        Returns:
            An integer that shows the status of the download process.
            There are 6 different return codes.

            OK (0): The download process completed successfully.
            WARNING (1): A warning occured during the download process.
            ERROR (2): An error occured during the download process.
            FILESIZE_ABORT (3): The corresponding url video file was larger or
                smaller from the given filesize limit.
            ALREADY (4): The given url is already downloaded.
            STOPPED (5): The download process was stopped by the user.

        """
        self._return_code = self.OK

        cmd = self._get_cmd(url, options, use_python_source)
        # import pdb; pdb.set_trace()
        self._create_process(cmd)

        if self._proc is not None:
            self._stderr_reader.attach_filedescriptor(self._proc.stderr)

        while self._proc_is_alive():
            stdout = self._proc.stdout.readline().rstrip()
            stdout = stdout.decode('UTF-8', 'ignore')
            # stdout = convert_item(stdout, to_unicode=True)

            if stdout:
                data_dict = extract_data(stdout)
                stdout2 = stdout.split()
                if len(stdout2) == 4 and stdout2[1] == '100%': # Only happens when file already exists
                    # import pdb; pdb.set_trace()
                    self._set_returncode(self.ALREADY)
                # self._extract_info(data_dict)
                self._hook_data(data_dict)

        # Read stderr after download process has been completed
        # We don't need to read stderr in real time
        print('stderr')
        while not self._stderr_queue.empty():
            stderr0 = self._stderr_queue.get_nowait().rstrip()
            # print(type(stderr0))
            stderr = stderr0.decode('UTF-8', 'ignore')
            # stderr = convert_item(stderr, to_unicode=True)
            # import pdb; pdb.set_trace()

            self._log(stderr)
            # import pdb; pdb.set_trace()
            # print(type(stderr))
            # print(type(stderr.decode('utf8', 'ignore')))
            # print(stderr.decode('utf8', 'ignore'))
            print(stderr)
            # import pdb; pdb.set_trace()

            if self._is_warning(stderr):
                self._set_returncode(self.WARNING)
            elif self._is_error(stderr):
                self._set_returncode(self.ERROR)

        # Set return code to ERROR if we could not start the download process
        # or the childs return code is greater than zero
        # NOTE: In Linux if the called script is just empty Python exits
        # normally (ret=0), so we cant detect this or similar cases
        # using the code below
        # NOTE: In Unix a negative return code (-N) indicates that the child
        # was terminated by signal N (e.g. -9 = SIGKILL)
        if self._proc is None or self._proc.returncode > 0:
            self._return_code = self.ERROR

        if self._proc is not None and self._proc.returncode > 0:
            self._log('Child process exited with non-zero code: {}'.format(self._proc.returncode))

        self._last_data_hook()

        return self._return_code

    def stop(self):
        """Stop the download process and set return code to STOPPED. """
        if self._proc_is_alive():

            if os.name == 'nt':
                # os.killpg is not available on Windows
                # See: https://bugs.python.org/issue5115
                #self._proc.kill()
                os.kill(self._proc.pid, signal.CTRL_C_EVENT)

                # When we kill the child process on Windows the return code
                # gets set to 1, so we want to reset the return code back to 0
                # in order to avoid creating logging output in the download(...)
                # method
                self._proc.returncode = 0
            else:
                os.killpg(self._proc.pid, signal.SIGKILL)

            self._set_returncode(self.STOPPED)

    def close(self):
        """Destructor like function for the object. """
        self._stderr_reader.join()

    def _set_returncode(self, code):
        """Set self._return_code only if the hierarchy of the given code is
        higher than the current self._return_code. """
        if code >= self._return_code:
            self._return_code = code

    def _is_error(self, stderr):
        return stderr.split(':')[0] == 'ERROR'

    def _is_warning(self, stderr):
        return stderr.split(':')[0] == 'WARNING'

    def _last_data_hook(self):
        """Set the last data information based on the return code. """
        data_dictionary = {}
        # import pdb; pdb.set_trace()

        if self._return_code == self.OK:
            data_dictionary['status'] = 'Finished'
        elif self._return_code == self.ERROR:
            data_dictionary['status'] = 'Error'
            data_dictionary['speed'] = ''
            data_dictionary['eta'] = ''
        elif self._return_code == self.WARNING:
            data_dictionary['status'] = 'Warning'
            data_dictionary['speed'] = ''
            data_dictionary['eta'] = ''
        elif self._return_code == self.STOPPED:
            data_dictionary['status'] = 'Stopped'
            data_dictionary['speed'] = ''
            data_dictionary['eta'] = ''
        elif self._return_code == self.ALREADY:
            data_dictionary['status'] = 'Already Downloaded'
        else:
            data_dictionary['status'] = 'Filesize Abort'

        self._hook_data(data_dictionary)

    def _extract_info(self, data):
        """Extract informations about the download process from the given data.

        Args:
            data (dict): Python dictionary that contains different
                keys. The keys are not standar the dictionary can also be
                empty when there are no data to extract. See extract_data().

        """
        if 'status' in data:
            if data['status'] == 'Already Downloaded':
                # Set self._return_code to already downloaded
                # and trash that key
                self._set_returncode(self.ALREADY)
                data['status'] = None

            if data['status'] == 'Filesize Abort':
                # Set self._return_code to filesize abort
                # and trash that key
                self._set_returncode(self.FILESIZE_ABORT)
                data['status'] = None

    def _log(self, data):
        """Log data using the callback function. """
        if self.log_data is not None:
            self.log_data(data)

    def _hook_data(self, data):
        """Pass data back to the caller. """
        if self.data_hook is not None:
            self.data_hook(data)

    def _proc_is_alive(self):
        """Returns True if self._proc is alive else False. """
        if self._proc is None:
            return False

        return self._proc.poll() is None

    def _get_cmd(self, url, options, use_python_source):
        """Build the subprocess command, minus the executable path.

        Args:
            url (string): URL string to download.
            options (list): Python list that contains youtube-dl options.

        Returns:
            Python list that contains the command to execute.

        """
        if os.name == 'nt' and not use_python_source:
            cmd = [self.youtubedl_path] + options + [url]
        else:
            # cmd = ['python_debug', self.youtubedl_path] + options + [url]
            # cmd = ['C:\\Users\\aalbe\\Anaconda3\\python.exe', self.youtubedl_path] + options + [url]
            # cmd = ['C:\\Users\\aalbe\\miniconda3\\envs\\py39\\python.exe', self.youtubedl_path] + options + [url]
            # cmd = ['C:\\Users\\aalbe\\miniconda3\\envs\\py3104\\python.exe', self.youtubedl_path] + options + [url]
            # cmd = ['C:\\Users\\aalbe\\miniconda3\\envs\\py3119\\python.exe', self.youtubedl_path] + options + [url]
            # cmd = ['C:\\Users\\aalbe\\miniconda3\\envs\\py3140\\python.exe', self.youtubedl_path] + options + [url]
            cmd = [self.youtubedl_path] + options + [url]
            # import pdb; pdb.set_trace()

        return cmd

    def setup_conda_env(self, env_root):
        """Setup the Conda environment for the subprocess.
        This method is used to setup the Conda environment for the subprocess
        in order to avoid any issues with missing DLLs or other dependencies.

        env_root (string): Absolute path to the Conda environment root directory, e.g. 'C:\\Users\\aalbe\\miniconda3\\envs\\py3140'.
        """
        env = os.environ.copy()

        # 1. Remove any Python 2.7 or base Conda path pollution
        env.pop("PYTHONPATH", None)
        env.pop("PYTHONHOME", None)

        # 2. Prepend the Conda environment's DLL directories (just like `conda activate` and VS do)
        conda_paths = [
            env_root,
            os.path.join(env_root, "Library", "mingw-w64", "bin"),
            os.path.join(env_root, "Library", "usr", "bin"),
            os.path.join(env_root, "Library", "bin"),
            os.path.join(env_root, "Scripts"),
            os.path.join(env_root, "bin"),
        ]
        env["PATH"] = ";".join(conda_paths) + ";" + env.get("PATH", "")
        env = {
            k.encode("utf-8") if isinstance(k, unicode) else k:
            v.encode("utf-8") if isinstance(v, unicode) else v
            for k, v in env.items()
        }
        return env

    def _create_process(self, cmd):
        """Create new subprocess.

        Args:
            cmd (list): Python list that contains the command to execute.

        """
        info = preexec = None

        # Keep a unicode copy of cmd for the log
        ucmd = cmd

        if os.name == 'nt':
            # Hide subprocess window
            info = subprocess.STARTUPINFO()
            info.dwFlags |= subprocess.STARTF_USESHOWWINDOW
        else:
            # Make subprocess the process group leader
            # in order to kill the whole process group with os.killpg
            preexec = os.setsid

        # Encode command for subprocess
        # Refer to http://stackoverflow.com/a/9951851/35070
        if sys.version_info < (3, 0):
            cmd = convert_item(cmd, to_unicode=False)

        py314_root = 'C:\\Users\\aalbe\\miniconda3\\envs\\py3140'
        env = self.setup_conda_env(py314_root)
        # print(env)

        try:
            cmd.insert(0, os.path.join(py314_root, "python.exe"))
            self._proc = subprocess.Popen(cmd,
                                          stdout=subprocess.PIPE,
                                          stderr=subprocess.PIPE,
                                          preexec_fn=preexec,
                                          startupinfo=info,
                                          env=env,
                                          # cwd='C:\\Downloads\\youtube-dl\\',
                                          cwd='C:\\github\\youtube-dl\\',
                                          creationflags=subprocess.CREATE_NEW_PROCESS_GROUP
                                          )

        except (ValueError, OSError) as error:
            self._log('Failed to start process: {}'.format(ucmd))
            self._log(convert_item(str(error), to_unicode=True))


def extract_data(stdout):
    """Extract data from youtube-dl stdout.

    Args:
        stdout (string): String that contains the youtube-dl stdout.

    Returns:
        Python dictionary. The returned dictionary can be empty if there are
        no data to extract else it may contain one or more of the
        following keys:

        'status'         : Contains the status of the download process.
        'path'           : Destination path.
        'extension'      : The file extension.
        'filename'       : The filename without the extension.
        'percent'        : The percentage of the video being downloaded.
        'eta'            : Estimated time for the completion of the download process.
        'speed'          : Download speed.
        'filesize'       : The size of the video file being downloaded.
        'playlist_index' : The playlist index of the current video file being downloaded.
        'playlist_size'  : The number of videos in the playlist.

    """
    # REFACTOR
    def extract_filename(input_data):
        path, fullname = os.path.split(input_data.strip("\""))
        filename, extension = os.path.splitext(fullname)

        return path, filename, extension

    data_dictionary = {}

    if not stdout:
        return data_dictionary

    # We want to keep the spaces in order to extract filenames with
    # multiple whitespaces correctly. We also keep a copy of the old
    # 'stdout' for backward compatibility with the old code
    print(stdout)
    stdout_with_spaces = stdout.split(' ')
    # for comp in stdout_with_spaces:
    #     print(comp),
    # print('')
    stdout = stdout.split()

    # import pdb; pdb.set_trace()
    stdout[0] = stdout[0].lstrip('\r')

    if stdout[0] == '[download]':
        # import pdb; pdb.set_trace()
        data_dictionary['status'] = 'Downloading'

        # Get path, filename & extension
        if stdout[1] == 'Destination:':
            path, filename, extension = extract_filename(' '.join(stdout_with_spaces[2:]))

            data_dictionary['path'] = path
            data_dictionary['filename'] = filename
            data_dictionary['extension'] = extension

        # Get progress info
        if '%' in stdout[1]:
            # import pdb; pdb.set_trace()
            if stdout[1] == '100%': 
                # import pdb; pdb.set_trace()
                data_dictionary['speed'] = ''
                data_dictionary['eta'] = ''
                data_dictionary['percent'] = '100%'
                data_dictionary['filesize'] = stdout[3]
            else:
                data_dictionary['percent'] = stdout[1]
                data_dictionary['filesize'] = stdout[3]
                data_dictionary['speed'] = stdout[5]
                data_dictionary['eta'] = stdout[7]

        # Get playlist info
        if stdout[1] == 'Downloading' and stdout[2] == 'video':
            data_dictionary['playlist_index'] = stdout[3]
            data_dictionary['playlist_size'] = stdout[5]
            data_dictionary['eta'] = "-"
            data_dictionary['percent'] = "-"
            data_dictionary['extension'] = "-"
            data_dictionary['filesize'] = "-"
            data_dictionary['path'] = ''
            data_dictionary['filename'] = ' '.join(stdout_with_spaces[6:])
            data_dictionary['extension'] = '-'

        # Remove the 'and merged' part from stdout when using ffmpeg to merge the formats
        if stdout[-3] == 'downloaded' and stdout [-1] == 'merged':
            stdout = stdout[:-2]
            stdout_with_spaces = stdout_with_spaces[:-2]

            data_dictionary['percent'] = '100%'

        # I fixed this, but I prefer it the way it was - the file path is in the "Title" column so you can click on it
        ## Get file already downloaded status
        #if stdout[-1] == 'archive':
        #    data_dictionary['status'] = 'Already Downloaded'
        #    path, filename, extension = extract_filename(' '.join(stdout_with_spaces[1:-4]))

        #    data_dictionary['path'] = path
        #    data_dictionary['filename'] = filename
        #    data_dictionary['extension'] = extension

        # Get filesize abort status
        if stdout[-1] == 'Aborting.':
            data_dictionary['status'] = 'Filesize Abort'

    elif stdout[0] == '[hlsnative]':
        # native hls extractor
        # see: https://github.com/rg3/youtube-dl/blob/master/youtube_dl/downloader/hls.py#L54
        data_dictionary['status'] = 'Downloading'

        if len(stdout) == 7:
            segment_no = float(stdout[6])
            current_segment = float(stdout[4])

            # Get the percentage
            percent = '{0:.1f}%'.format(current_segment / segment_no * 100)
            data_dictionary['percent'] = percent

    elif stdout[0] == '[ffmpeg]':
        data_dictionary['status'] = 'Post Processing'

        # Get final size
        if stdout[1] == 'Size':
            data_dictionary['filesize'] = stdout[2]
            data_dictionary['percent'] = '100%'

        # Get final extension after merging process
        if stdout[1] == 'Merging':
            path, filename, extension = extract_filename(' '.join(stdout_with_spaces[4:]))

            data_dictionary['path'] = path
            data_dictionary['filename'] = filename
            data_dictionary['extension'] = extension

        # Get final extension ffmpeg post process simple (not file merge)
        if stdout[1] == 'Destination:':
            path, filename, extension = extract_filename(' '.join(stdout_with_spaces[2:]))

            data_dictionary['path'] = path
            data_dictionary['filename'] = filename
            data_dictionary['extension'] = extension

        # Get final extension after recoding process
        if stdout[1] == 'Converting':
            path, filename, extension = extract_filename(' '.join(stdout_with_spaces[8:]))

            data_dictionary['path'] = path
            data_dictionary['filename'] = filename
            data_dictionary['extension'] = extension

    elif stdout[0][0] != '[' or stdout[0] == '[debug]':
        pass  # Just ignore this output

    elif stdout[0] == '[info]':
        # data_dictionary['status'] = 'Post Processing'
        pass
    elif stdout[0] == '[Metadata]':
        data_dictionary['status'] = 'Post Processing'
    elif stdout[0] == '[EmbedSubtitle]':
        data_dictionary['status'] = 'Post Processing'
    elif stdout[0] == '[Sleeping]':
        status = 'Sleeping ' + ' '.join(stdout[1:])
        data_dictionary['status'] = status
    else:
        # import pdb; pdb.set_trace()
        # print('Unrecognized stdout: ' + stdout_with_spaces)
        data_dictionary['status'] = 'Pre Processing'

    return data_dictionary
