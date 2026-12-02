/*
Copyright 2016-2018 Stanislav Liberman

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package counters

import (
	"errors"
	"fmt"

	"github.com/lirm/aeron-go/aeron/logging"

	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/flyweight"
	"github.com/lirm/aeron-go/aeron/util"
	"github.com/lirm/aeron-go/aeron/util/memmap"
)

var logger = logging.MustGetLogger("counters")

const (
	CncFile                 = "cnc.dat"
	CurrentCncVersion int32 = 512 // util.SemanticVersionCompose(0, 2, 0)

	// MetaDataLength is the length of the cnc meta data section (two cache lines); a cnc file shorter than this has not
	// been populated by the driver yet.
	MetaDataLength = 128 // 2 * util.CacheLineLength
)

// ErrCncTooShort is returned by MapFile for a cnc file that is empty or shorter than MetaDataLength: the driver is still
// creating it.
var ErrCncTooShort = errors.New("aeron cnc file too short")

// ErrCncNotInitialised is returned by MapFile when the driver has created the cnc file but not yet written its version.
var ErrCncNotInitialised = errors.New("aeron cnc file not initialised: version=0")

/**
 * Description of the command and control file used between driver and clients.
 * <p>
 * File Layout
 * <pre>
 *  +-----------------------------+
 *  |          Meta Data          |
 *  +-----------------------------+
 *  |      to-driver Buffer       |
 *  +-----------------------------+
 *  |      to-clients Buffer      |
 *  +-----------------------------+
 *  |   Counters Metadata Buffer  |
 *  +-----------------------------+
 *  |    Counters Values Buffer   |
 *  +-----------------------------+
 *  |          Error Log          |
 *  +-----------------------------+
 * </pre>
 * <p>
 * Meta Data Layout (CnC Version 0.2.0 => 512)
 * <pre>
 *   0                   1                   2                   3
 *   0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
 *  +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 *  |                      Aeron CnC Version                        |
 *  +---------------------------------------------------------------+
 *  |                   to-driver buffer length                     |
 *  +---------------------------------------------------------------+
 *  |                  to-clients buffer length                     |
 *  +---------------------------------------------------------------+
 *  |               Counters Metadata buffer length                 |
 *  +---------------------------------------------------------------+
 *  |                Counters Values buffer length                  |
 *  +---------------------------------------------------------------+
 *  |                   Error Log buffer length                     |
 *  +---------------------------------------------------------------+
 *  |                   Client Liveness Timeout                     |
 *  |                                                               |
 *  +---------------------------------------------------------------+
 *  |                    Driver Start Timestamp                     |
 *  |                                                               |
 *  +---------------------------------------------------------------+
 *  |                         Driver PID                            |
 *  |                                                               |
 *  +---------------------------------------------------------------+
 * </pre>
 *
 * See also <a href="https://github.com/real-logic/aeron/blob/master/aeron-client/src/main/cpp/CncFileDescriptor.h">CncFileDescriptor.h</a>.
 */
type MetaDataFlyweight struct {
	flyweight.FWBase

	CncVersion flyweight.Int32Field

	toDriverBufLen       flyweight.Int32Field
	toClientBufLen       flyweight.Int32Field
	metadataBufLen       flyweight.Int32Field
	valuesBufLen         flyweight.Int32Field
	errorLogLen          flyweight.Int32Field
	ClientLivenessTo     flyweight.Int64Field
	DriverStartTimestamp flyweight.Int64Field
	DriverPid            flyweight.Int64Field

	ToDriverBuf  flyweight.RawDataField
	ToClientsBuf flyweight.RawDataField
	MetaDataBuf  flyweight.RawDataField
	ValuesBuf    flyweight.RawDataField
	ErrorBuf     flyweight.RawDataField
}

func (m *MetaDataFlyweight) Wrap(buf *atomic.Buffer, offset int) flyweight.Flyweight {
	pos := offset
	pos += m.CncVersion.Wrap(buf, pos)
	pos += m.toDriverBufLen.Wrap(buf, pos)
	pos += m.toClientBufLen.Wrap(buf, pos)
	pos += m.metadataBufLen.Wrap(buf, pos)
	pos += m.valuesBufLen.Wrap(buf, pos)
	pos += m.errorLogLen.Wrap(buf, pos)
	pos += m.ClientLivenessTo.Wrap(buf, pos)
	pos += m.DriverStartTimestamp.Wrap(buf, pos)
	pos += m.DriverPid.Wrap(buf, pos)

	pos = int(util.AlignInt32(int32(pos), util.CacheLineLength*2))

	pos += m.ToDriverBuf.Wrap(buf, pos, m.toDriverBufLen.Get())
	pos += m.ToClientsBuf.Wrap(buf, pos, m.toClientBufLen.Get())
	pos += m.MetaDataBuf.Wrap(buf, pos, m.metadataBufLen.Get())
	pos += m.ValuesBuf.Wrap(buf, pos, m.valuesBufLen.Get())
	pos += m.ErrorBuf.Wrap(buf, pos, m.errorLogLen.Get())

	m.SetSize(pos - offset)
	return m
}

// FileLengthSufficient reports whether a cnc file of fileLen bytes holds the meta data and every buffer the meta data
// declares (Java CncFileDescriptor.isCncFileLengthSufficient).
func (m *MetaDataFlyweight) FileLengthSufficient(fileLen int) bool {
	required := int64(MetaDataLength) + int64(m.toDriverBufLen.Get()) + int64(m.toClientBufLen.Get()) +
		int64(m.metadataBufLen.Get()) + int64(m.valuesBufLen.Get()) + int64(m.errorLogLen.Get())
	return int64(fileLen) >= required
}

// MapFile maps an existing cnc file. The caller owns the returned mapping; on error nothing stays mapped. It returns
// ErrCncTooShort for a file shorter than MetaDataLength and ErrCncNotInitialised for version 0; errors from opening the
// file (such as os.ErrNotExist) are returned as they are.
func MapFile(filename string) (*MetaDataFlyweight, *memmap.File, error) {

	logger.Debugf("Trying to map file: %s", filename)
	cncMap, err := memmap.MapExisting(filename, 0, 0)
	if errors.Is(err, memmap.ErrEmptyFile) {
		return nil, nil, fmt.Errorf("%w: size=0", ErrCncTooShort)
	}
	if err != nil {
		return nil, nil, err
	}

	if cncMap.GetMemorySize() < MetaDataLength {
		size := cncMap.GetMemorySize()
		_ = cncMap.Close()
		return nil, nil, fmt.Errorf("%w: size=%d", ErrCncTooShort, size)
	}

	cncBuffer := atomic.MakeBuffer(cncMap.GetMemoryPtr(), cncMap.GetMemorySize())
	var meta MetaDataFlyweight
	meta.Wrap(cncBuffer, 0)

	cncVer := meta.CncVersion.Get()
	logger.Debugf("Mapped %s for ver %d", filename, cncVer)

	if cncVer == 0 {
		_ = cncMap.Close()
		return nil, nil, ErrCncNotInitialised
	}
	if CurrentCncVersion != cncVer {
		_ = cncMap.Close()
		return nil, nil, fmt.Errorf("aeron cnc file version not understood: version=%d", cncVer)
	}

	return &meta, cncMap, nil
}
