'''
Data Flow:
Always Check for and Store comments
Store masterHeader, calculate number of fields
Verify csv data following header against number of fields
compare following files header against masterHeader

Callstack
csvjoiner > Loop over files(parsefile > parseline) >
  writeCSV > verifyOut[file_len()]

Jobid is based on parent directory of csv files
Hostname is determined from csv file name
  Example:
  test/data/collate/goodSample_123/asus-papiex-549-0.csv
  Hostname: `asus`
  Jobid: `goodSample_123`
'''

from glob import glob
from locale import getpreferredencoding
from logging import getLogger
from os import path, remove, makedirs
from re import findall, search
from shutil import copyfile

from epmt.epmtlib import epmt_logging_init, logfn

logger = getLogger(__name__)


class InvalidFileFormat(RuntimeError):
    '''
    wrapped RuntimeError representing an error regarding file format
    '''


def rename_bad_files(outfile, errdir, badfiles):
    '''
    outfile is argument to csvjoiner
    errdir is place for output
    badfiles is possibly empty list of files that errored in parsing
    '''
    logger.debug("%s,%s,%s", outfile, errdir, str(badfiles))
    if not errdir:
        logger.warning("No error dir specified, skipping renaming of bad CSV files!")
        return badfiles
    ed = path.normpath(errdir)
    if not path.exists(ed):
        try:
            makedirs(ed)
        except OSError as e:
            logger.error("makedirs(%s): %s, skipping renaming of bad CSV files!", ed, str(e))
            return badfiles
    renamed_badfiles = []
    for f in badfiles:
        p = path.basename(path.normpath(f))
        fn = ed + "/" + p + ".error"
        logger.debug("copyfile(%s,%s)", f, fn)
        try:
            copyfile(f, fn)
            remove(f)
            renamed_badfiles.append(fn)
        except Exception as e:
            logger.error("copyfile(%s,%s) or remove(%s) failed: %s", f, fn, f, str(e))
            renamed_badfiles.append(f)
    return renamed_badfiles


def parseFile(inputfile, masterHeader, masterHeaderFile, delim, commentDelim):
    """
    Take file and parameters for parsing return tuple of csv data
    to be passed to writeCSV then verifyOut

        file - Single CSV File to parse for comment,header and data
        masterHeader - Current MasterHeader for comparison against file
        headerFound - State, used to keep track of when header is found for data appending
        headerDelimCount - State, Regex count of header columns
        delim - Delimiter specified from csvjoiner used in parseline
        commentDelim - Delimiter specified from csvjoiner used in parseline

    Returns: tuple(comments list, masterHeader string, datas list)
    """
    file_lines = []
    comments = []
    datas = []
    line = ""
    data = ""
    header_found = False
    header_delim_count = 0

    try:
        with open(inputfile, encoding=getpreferredencoding(False)) as fp:
            file_lines += fp.read().splitlines()
    except Exception as e:
        logger.error("Failed to read file %s: %s", inputfile, str(e))
        return (comments, masterHeader, masterHeaderFile, None)

    for line in file_lines:
        line = line.strip('\r\n')
        # line is blank
        if not line:
            continue
        # line is comment
        if line.startswith(commentDelim):
            logger.debug("File %s: comment %s", inputfile, line)
            comments.append(line)
            continue
        try:
            _header, data, header_delim_count, header_found, masterHeader, masterHeaderFile = parseLine(
                inputfile, line, masterHeader, masterHeaderFile, header_delim_count, header_found, delim)
            if data:
                datas.append(data)
            logger.debug("File %s: data %s", inputfile, str(data))
        except BaseException:
            return ([], masterHeader, masterHeaderFile, [])
    return (comments, masterHeader, masterHeaderFile, datas)


def parseLine(infile, line, masterHeader, masterHeaderFile, headerDelimCount, headerFound, delim):
    """
    Parse single line of file with parameters of current status, returning post status and line info

    Check for 3 possible conditions:
      - line is comment
      - we have no header: set it
      - header is known: line is data
    """
    delimiter_pattern = r"(?<!\\)" + delim
    line_delim_count = len(findall(delimiter_pattern, line))
    # we have no header: set it
    # Set Header, compare against Master
    if not headerFound: #headerFound is False:
        # logger.debug("Found Header: {}".format(header))
        # if "hostname" not in header:
        #     # Adding host to header
        #     logger.info("Header missing \"hostname\"")
        #     header += ",hostname"
        #     hostFlag = True
        headerFound = True
        headerDelimCount = line_delim_count
        if not masterHeader:
            masterHeader = line
            masterHeaderFile = infile
            logger.info("Master header file: %s", masterHeaderFile)
            logger.info("Master header count: %d", headerDelimCount)
            logger.info("Master header set: %s", masterHeader)
            return (line, None, headerDelimCount, headerFound, masterHeader, masterHeaderFile)
        if line != masterHeader:
            logger.error("Header mismatch: File %s does not match master file %s", infile, masterHeaderFile)
            logger.error("Header: %s", line)
            logger.error("Master: %s", masterHeader)
            raise InvalidFileFormat()
        return (None, None, headerDelimCount, headerFound, masterHeader, masterHeaderFile)
    # header is known: line is data
    # match data against header
    if headerFound and line != "":
        # if(hostFlag):
        #     fn = path.basename(infile).split("-papiex")
        #     if(len(fn) > 1):
        #         host = fn[0]
        #         line = line + ',' + host
        #     else:
        #         logger.warning("{} filename missing host before -papiex".format(str(fn[0])))
        #         raise ValueError("Invalid filename -- missing host")
        if line_delim_count == headerDelimCount:
            return (None, line, headerDelimCount, headerFound, masterHeader, masterHeaderFile)
        logger.error(
            "File: %s, Header: %s delimiters, but this row has %s delimiters",
            infile, str(headerDelimCount), str(line_delim_count))
        logger.error("Row: %s", line)
        logger.error("Master File: %s", masterHeaderFile)
        logger.error("Master header: %s", masterHeader)
        raise InvalidFileFormat()


def writeCSV(outfile, comments, masterHeader, dataList):
    """
    Write our output file
    Here All Aggregated data is written to an output file in the pwd

    outfile - csv name to write to pwd
    ex:
        asus-collated-papiex-2-0.csv

    comments - Aggregated list of comments
    ex:
        ['comment1','comment2','...']

    masterHeader - String holding header to be written
    ex:
        "tags,hostname,exename,path,args,exitcode,pid,..."

    dataList - Aggregated list of csv data
    ex:
        [",asus,sleep,/bin/sleep,1,0,26577,0,26576,26497"]

    """
    try:
        logger.info("Writing file(%s)", outfile)
        # write comments
        with open(outfile, 'w', encoding=getpreferredencoding(False)) as f:
            for item in comments:
                f.write(f"{item}\n")
        # write header
            f.write(f"{masterHeader}")
            f.write("\n")
        # write data
            for item in dataList:
                f.write(f"{item}\n")
    except Exception as e:  # parent of IOError, OSError
        logger.error("Error writing output file %s, removing...: %s", outfile, str(e))
        remove(outfile)
        return False
    return True


def verifyOut(fileList, outfile):
    """
    VerifyOut will take a list of files, count the csv files and compare the length against the outfile.
    Count lines in input directory compare result with length of output file lines

    Return: True if line count matches
    """
    output_lines = file_len(outfile)
    lines = 0
    for file in fileList:
        lines += file_len(file)
    header_count = len(fileList)
    result = lines - (header_count - 1)
    logger.debug("%s input files have %s lines", len(fileList), lines)
    logger.debug("%s output file has %s lines", outfile, output_lines)
    logger.debug("%s output file expected %s lines", outfile, result)
    if result != output_lines:
        logger.error(
            "Output file %s smaller than expected, off by %s lines, expected %s",
            outfile, result - output_lines, result)
        logger.error("Input files %s have %s lines", str(fileList), str(lines))
        logger.error("Total header lines removed - 1 %s", str(header_count))
        return False

    return True


def file_len(fname):
    """
    Helper function that returns the number of file lines
    """
    ind = None
    with open(fname, encoding=getpreferredencoding(False)) as f:
        for i, _ln in enumerate(f):
            ind = i
    return ind + 1


def determine_output_filename(instr):
    '''
    Derive the collated output filename from a papiex input CSV path.

    Extracts the job ID from the parent directory name and the hostname
    from the filename, then constructs a collated output filename.
    Returns an empty string if parsing fails.
    '''
    try:
        jobid = path.basename(path.dirname(path.abspath(instr)))
        logger.debug("jobid %s", jobid)
        m = search('(.+)-papiex-.+\\.csv', path.basename(instr))
        logger.debug("host %s", m.group(1))
        outfile = m.group(1) + "-collated" + "-papiex-" + jobid + "-0.csv"
    except Exception as e:
        logger.error("Could not determine output file name from %s: %s", instr, str(e))
        return ""
    logger.info("Output file set as %s", outfile)
    return outfile

@logfn
def csvjoiner(indir,
              outfile="",
              outpath="",
              delim=',', comment='#', debug=0, keep_going=True, errdir="/tmp/"):
    """
    CSVJoiner will collate the csv files within the indir
    The resulting collated file can be designated with outfile parameter.
        indir - String location of CSV Files to collate
        outfile - string file name for output
        delim - CSV Delimiter character defaults to comma
        comment - CSV Comment character defaults to hashtag
        debug - Defaults to intlvl=2, set "false" to disable debug
    """

    epmt_logging_init(intlvl=debug, check=True)
    logger.debug("indir=%s,outfile=%s,delim=%s,comment=%s,keep_going=%s,errdir=%s",
                 str(indir), outfile, delim, comment, keep_going, errdir)

    # Comments Outer
    comments_list = []

    # List of corrupted CSV files not joined
    badfiles = []

    # Header
    master_header = ""
    master_header_file = ""

    # Data
    data_list = []

    # String (Directory) Mode ##################################
    if isinstance(indir, str):
        if not path.isdir(indir):
            logger.error("%s does not exist or is not a directory", indir)
            return False, None, badfiles
        logger.info("Collate in directory %s", indir)
        file_list = sorted(glob(indir + "/*.csv"))
        logger.debug("Filelist:%s", file_list)

    # List Mode #########################################
    if isinstance(indir, list):
        logger.info("Collate list")
        file_list = indir
        if len(file_list) != len(set(file_list)):
            logger.warning("Input has duplicates")
            if not keep_going:
                return False, None, badfiles

        file_list = sorted(list(set(file_list)))
        for test in file_list:
            if not path.isfile(test):
                logger.error("%s does not exist or is not a file", test)
                return False, None, badfiles

    if len(file_list) == 0:
        logger.warning("%s has no CSV files to concatenate", indir)
        return True, None, badfiles

    if any("collated" in filename for filename in file_list):
        logger.error("Collated output file in input")
        return False, None, badfiles

    if outfile == "":
        outfile = determine_output_filename(file_list[0])
        if outfile == "":
            return False, None, badfiles

    outfile = outpath + outfile
    if path.exists(outfile):
        logger.error("Output %s already exists", outfile)
        return False, None, badfiles

    # iterate each file building result
    badfiles = []
    badfiles_renamed = []
    for f in file_list:
        logger.info("Collating file:%s", f)
        comments, master_header, master_header_file, data = parseFile(
            f, master_header, master_header_file, delim, comment)
        if not data:
            badfiles.append(f)
        else:
            comments_list += comments
            data_list += data

    if badfiles:
        logger.debug("parseFile returned some bad files: %s", str(badfiles))
        if not keep_going:
            return False, None, badfiles
        badfiles_renamed = rename_bad_files(outfile, errdir, badfiles)

    if all( [ master_header, master_header_file, data_list ] ):
        rv = writeCSV(outfile, comments_list, master_header, data_list)
        if rv and verifyOut(list(set(file_list) - set(badfiles)), outfile):
            return True, outfile, badfiles_renamed
        return False, None, badfiles_renamed

    logger.error("Missing dataList, masterHeader or masterHeaderFile: %s", str(file_list))
    return False, None, badfiles_renamed
