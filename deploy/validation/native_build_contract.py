"""Inspect static/shared CMake compile records without assuming one per source."""
import posixpath
import shlex

TARGETS=('dfkv_core','dfkv')


def normalized(directory,path):
    return posixpath.normpath(path if path.startswith('/') else posixpath.join(directory,path))


def command(row):
    flags=row.get('arguments')
    if flags is None:
        if type(row.get('command'))is not str:raise ValueError('compile command string required')
        flags=shlex.split(row['command'])
    if not isinstance(flags,list) or not flags or any(type(value)is not str for value in flags):
        raise ValueError('compile arguments must be a nonempty string list')
    if any(flag.startswith('@')for flag in flags):raise ValueError('uninspected compiler response file')
    if flags.count('-c')!=1 or flags.index('-c')+1==len(flags):
        raise ValueError('exactly one -c source operand required')
    if normalized(row['directory'],flags[flags.index('-c')+1])!=normalized(row['directory'],row['file']):
        raise ValueError('command source differs from compile file field')
    if flags.count('-o')!=1:raise ValueError('exactly one -o output operand required')
    output=row.get('output')
    if output is not None and type(output)is not str:raise ValueError('compile output string required')
    if '-o' in flags:
        index=flags.index('-o')
        if index+1==len(flags):raise ValueError('compile output missing after -o')
        selected=flags[index+1]
        if output is not None and normalized(row['directory'],output)!=normalized(row['directory'],selected):
            raise ValueError('compile output field differs from -o')
        output=selected
    if type(output)is not str:raise ValueError('compile output required to identify CMake target')
    output=normalized(row['directory'],output)
    parts=output.split('/')
    targets=[parts[index+1][:-4] for index,part in enumerate(parts[:-1])
             if part=='CMakeFiles' and parts[index+1].endswith('.dir')]
    if len(targets)!=1 or targets[0]not in TARGETS:raise ValueError('unexpected or ambiguous CMake output target')
    return targets[0],flags,output


def debug_flags(flags):
    optimization=[flag for flag in flags if flag.startswith('-O')]
    level=None
    levels={'-g':2,'-g0':0,'-g1':1,'-g2':2,'-g3':3,
            '-ggdb':2,'-ggdb0':0,'-ggdb1':1,'-ggdb2':2,'-ggdb3':3}
    for flag in flags:
        if flag in levels:level=levels[flag]
    unsupported=[flag for flag in flags if flag.startswith('-g')and flag not in levels]
    supported=(not unsupported and all(flag=='-O0'for flag in optimization) and level in(2,3)
               and not any(flag.startswith('-flto')for flag in flags))
    return dict(optimization_flags=optimization,debug_level=level,unsupported_debug_flags=unsupported,unoptimized_debug_supported=supported)


def analyze(database,source):
    """Return both target records and explicit failures; never pick the first."""
    if not isinstance(database,list) or type(source)is not str or not source.startswith('/'):
        raise ValueError('compile database list and absolute source required')
    report=dict(source_file=source,matching_entry_count=0,targets={},errors=[],passed=False,
                scope='compile compatibility only; not symbol, capture or native success')
    grouped={target:[]for target in TARGETS}
    for row in database:
        if not isinstance(row,dict) or type(row.get('file'))is not str:continue
        directory=row.get('directory','')
        if type(directory)is not str:directory=''
        if normalized(directory,row['file'])!=posixpath.normpath(source):continue
        report['matching_entry_count']+=1
        try:
            if not directory.startswith('/'):raise ValueError('absolute compile directory required')
            target,flags,output=command(row)
            grouped[target].append(dict(record=row,output=output,**debug_flags(flags)))
        except (ValueError,KeyError,TypeError)as error:
            report['errors'].append(str(error))
    for target,rows in grouped.items():
        if len(rows)!=1:
            report['errors'].append(target+': expected one target record, found '+str(len(rows)))
            continue
        report['targets'][target]=rows[0]
        if not rows[0]['unoptimized_debug_supported']:
            report['errors'].append(target+': optimized or insufficient-debug layout outside capture contract')
    report['passed']=not report['errors']
    return report
